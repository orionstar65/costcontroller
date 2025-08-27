package scheduler

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	infrav1alpha1 "bitbucket.org/pryoninc/costcontroller/api/v1alpha1"
	"github.com/adhocore/gronx"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

type ScheduledEvent int

const (
	EventUnknown ScheduledEvent = iota
	EventScaleDown
	EventScaleUp
)

func (e ScheduledEvent) String() string {
	switch e {
	case EventScaleDown:
		return "scale-down"
	case EventScaleUp:
		return "scale-up"
	default:
		return "unknown"
	}
}

type Client struct {
	mu      sync.Mutex
	jobs    map[types.UID]*Job
	gron    *gronx.Gronx
	kclient kclient.Client
}

type Job struct {
	ctx          context.Context
	cancel       context.CancelFunc
	name         string
	spec         infrav1alpha1.ScalePolicySpec
	namespaces   []string
	replicaCache map[types.NamespacedName]CachedReplica

	gron    *gronx.Gronx
	kclient kclient.Client
}

type CachedReplica struct {
	Kind     string
	Replicas int32
}

func New(gron *gronx.Gronx, kclient kclient.Client) *Client {
	return &Client{
		jobs:    make(map[types.UID]*Job),
		gron:    gron,
		kclient: kclient,
	}
}

func (c *Client) CreateOrUpdate(policy *infrav1alpha1.ScalePolicy) {
	c.mu.Lock()
	defer c.mu.Unlock()

	uid := policy.GetUID()
	old, exists := c.jobs[uid]

	if exists {
		if equality.Semantic.DeepEqual(policy.Spec, old.spec) {
			return
		}

		old.cancel()
	}

	ctx, cancel := context.WithCancel(context.Background())
	job := &Job{
		ctx:          ctx,
		cancel:       cancel,
		name:         policy.GetName(),
		spec:         policy.Spec,
		namespaces:   policy.Spec.Namespaces,
		replicaCache: make(map[types.NamespacedName]CachedReplica),
		gron:         c.gron,
		kclient:      c.kclient,
	}

	c.jobs[uid] = job
	go job.Run()
}

func (c *Client) Delete(uid types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job, ok := c.jobs[uid]
	if ok {
		job.cancel()
		delete(c.jobs, uid)
	}
}

func (j *Job) Run() {
	for {
		nextDown, err := gronx.NextTick(j.spec.Sleep, false)
		if err != nil {
			return
		}
		nextUp, err := gronx.NextTick(j.spec.Wake, false)
		if err != nil {
			return
		}

		var nextEvent ScheduledEvent
		var waitDuration time.Duration

		if nextDown.Before(nextUp) {
			nextEvent = EventScaleDown
			waitDuration = time.Until(nextDown)
			log.Printf("next event is scale down with duration %f\n", waitDuration.Seconds())
		} else {
			nextEvent = EventScaleUp
			waitDuration = time.Until(nextUp)
			log.Printf("next event is scale up with duration %f\n", waitDuration.Seconds())

		}

		timer := time.NewTimer(waitDuration)
		select {
		case <-timer.C:
			switch nextEvent {
			case EventScaleDown:
				if j.spec.Suspend {
					log.Println("suspend is true skipping scale down")
					continue
				}
				log.Println("running scale down")
				j.scaleDown()
				j.save()
			case EventScaleUp:
				if j.spec.Suspend {
					log.Println("suspend is true skipping scale up")
					continue
				}
				log.Println("running scale up")
				j.load()
				j.scaleUp()
			}
		case <-j.ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()
	}
}

func (j *Job) scaleDown() {
	for _, namespace := range j.namespaces {
		// Deployments
		var deployments appsv1.DeploymentList
		err := j.kclient.List(j.ctx, &deployments, kclient.InNamespace(namespace))
		if err != nil {
			log.Printf("failed to list deployments: %v\n", err)
			return
		}

		for _, d := range deployments.Items {
			key := types.NamespacedName{Name: d.Name, Namespace: d.Namespace}
			if d.Spec.Replicas != nil && *d.Spec.Replicas > 0 {
				j.replicaCache[key] = CachedReplica{
					Kind:     "Deployment",
					Replicas: *d.Spec.Replicas,
				}
				var zero int32 = 0
				d.Spec.Replicas = &zero
				if err := j.kclient.Update(j.ctx, &d); err != nil {
					log.Printf("failed to scale down deployment %s: %v\n", d.Name, err)
				}
			}
		}

		// StatefulSets
		var stsList appsv1.StatefulSetList
		err = j.kclient.List(j.ctx, &stsList, kclient.InNamespace(namespace))
		if err != nil {
			log.Printf("failed to list statefulsets: %v\n", err)
			return
		}

		for _, s := range stsList.Items {
			key := types.NamespacedName{Name: s.Name, Namespace: s.Namespace}
			if s.Spec.Replicas != nil && *s.Spec.Replicas > 0 {
				j.replicaCache[key] = CachedReplica{
					Kind:     "Statefulset",
					Replicas: *s.Spec.Replicas,
				}
				var zero int32 = 0
				s.Spec.Replicas = &zero
				if err := j.kclient.Update(j.ctx, &s); err != nil {
					log.Printf("failed to scale down statefulset %s: %v\n", s.Name, err)
				}
			}
		}
	}
}

func (j *Job) scaleUp() {
	for key, cached := range j.replicaCache {
		switch cached.Kind {
		case "Deployment":
			var d appsv1.Deployment
			if err := j.kclient.Get(j.ctx, key, &d); err != nil {
				log.Printf("failed to get deployment %s: %v\n", key.Name, err)
				continue
			}
			d.Spec.Replicas = &cached.Replicas
			if err := j.kclient.Update(j.ctx, &d); err != nil {
				log.Printf("failed to scale up deployment %s: %v\n", key.Name, err)
			}
		case "Statefulset":
			var s appsv1.StatefulSet
			if err := j.kclient.Get(j.ctx, key, &s); err != nil {
				log.Printf("failed to get statefulset %s: %v\n", key.Name, err)
				continue
			}
			s.Spec.Replicas = &cached.Replicas
			if err := j.kclient.Update(j.ctx, &s); err != nil {
				log.Printf("failed to scale up statefulset %s: %v\n", key.Name, err)
			}
		default:
			log.Printf("i shouldn't be here key: %s, kind: %s\n", key, cached.Kind)
			return
		}
	}

	// Clear the cache after scaling up
	j.replicaCache = make(map[types.NamespacedName]CachedReplica)
}

func (j *Job) save() {
	data := make(map[string]CachedReplica)
	for k, v := range j.replicaCache {
		data[k.String()] = v
	}

	out, err := json.Marshal(data)
	if err != nil {
		log.Printf("failed to save replica cache for policy %s", j.name)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      j.name,
			Namespace: getControllerNamespace(),
		},
		Data: map[string]string{
			"replicaCache": string(out),
		},
	}

	err = j.kclient.Create(j.ctx, cm)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			existing := &corev1.ConfigMap{}
			getErr := j.kclient.Get(j.ctx, types.NamespacedName{Name: j.name, Namespace: getControllerNamespace()}, existing)
			if getErr != nil {
				log.Printf("failed to retrieve cached configmap on save")
				return
			}

			existing.Data["replicaCache"] = string(out)
			updErr := j.kclient.Update(j.ctx, existing)
			if updErr != nil {
				log.Printf("failed to updated cached configmap on save")
				return
			}
		}
	}
}

func (j *Job) load() {
	cm := &corev1.ConfigMap{}
	err := j.kclient.Get(j.ctx, types.NamespacedName{Name: j.name, Namespace: getControllerNamespace()}, cm)
	if err != nil {
		log.Printf("failed to retrieve cached configmap on load")
	}

	strData, ok := cm.Data["replicaCache"]
	if !ok {
		log.Printf("failed to serialize cached configmap on load")
		return
	}

	data := map[string]CachedReplica{}
	err = json.Unmarshal([]byte(strData), &data)
	if err != nil {
		log.Printf("failed to unmarshal cached configmap on load")
		return
	}

	count := 0
	j.replicaCache = make(map[types.NamespacedName]CachedReplica)
	for k, v := range data {
		parts := strings.Split(k, "/")
		if len(parts) != 2 {
			// should never happen but scary
			continue
		}

		count++
		j.replicaCache[types.NamespacedName{
			Namespace: parts[0],
			Name:      parts[1],
		}] = v

	}
	log.Printf("found %d cached entries", count)
}

func getControllerNamespace() string {
	ns := os.Getenv("POD_NAMESPACE")
	if ns == "" {
		return "default"
	}
	return ns
}
