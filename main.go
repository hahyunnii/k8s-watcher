package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

type MultiResourceWatcher struct {
	client     *kubernetes.Clientset
	pods       map[string]*corev1.Pod
	services   map[string]*corev1.Service
	nodes      map[string]*corev1.Node
	namespaces map[string]*corev1.Namespace
}

func newKubernetesClient() (*kubernetes.Clientset, error) {
	var config *rest.Config
	var err error

	config, err = rest.InClusterConfig()
	if err != nil {
		home := homedir.HomeDir()
		kubeconfig := filepath.Join(home, ".kube", "config")
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubernetes 설정을 찾을 수 없습니다: %v", err)
		}
	}

	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("kubernetes 클라이언트 생성 실패: %v", err)
	}

	_, err = client.CoreV1().Namespaces().List(context.TODO(), metav1.ListOptions{Limit: 1})
	if err != nil {
		return nil, fmt.Errorf("kubernetes 서버 연결 실패: %v", err)
	}

	fmt.Println("✅ Kubernetes 클라이언트 연결 성공!")
	return client, nil
}

func NewMultiResourceWatcher() (*MultiResourceWatcher, error) {
	client, err := newKubernetesClient()
	if err != nil {
		return nil, err
	}

	return &MultiResourceWatcher{
		client:     client,
		pods:       make(map[string]*corev1.Pod),
		services:   make(map[string]*corev1.Service),
		nodes:      make(map[string]*corev1.Node),
		namespaces: make(map[string]*corev1.Namespace),
	}, nil
}

// Pod 이벤트 핸들러
func (w *MultiResourceWatcher) onPodAdded(obj interface{}) {
	pod := obj.(*corev1.Pod)
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	w.pods[key] = pod

	fmt.Printf("[Pod 생성] %s\n", key)
	fmt.Printf("  상태: %s | IP: %s | 노드: %s\n", pod.Status.Phase, pod.Status.PodIP, pod.Spec.NodeName)
}

func (w *MultiResourceWatcher) onPodUpdated(oldObj, newObj interface{}) {
	newPod := newObj.(*corev1.Pod)
	oldPod := oldObj.(*corev1.Pod)
	key := fmt.Sprintf("%s/%s", newPod.Namespace, newPod.Name)
	w.pods[key] = newPod

	if oldPod.Status.Phase != newPod.Status.Phase {
		fmt.Printf("[Pod 상태변경] %s: %s -> %s\n", key, oldPod.Status.Phase, newPod.Status.Phase)
	}
}

func (w *MultiResourceWatcher) onPodDeleted(obj interface{}) {
	pod := obj.(*corev1.Pod)
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	delete(w.pods, key)
	fmt.Printf("[Pod 삭제] %s\n", key)
}

// Service 이벤트 핸들러
func (w *MultiResourceWatcher) onServiceAdded(obj interface{}) {
	svc := obj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
	w.services[key] = svc

	ports := []string{}
	for _, port := range svc.Spec.Ports {
		ports = append(ports, fmt.Sprintf("%d:%d", port.Port, port.TargetPort.IntVal))
	}

	fmt.Printf("[Service 생성] %s\n", key)
	fmt.Printf("  타입: %s | ClusterIP: %s | Ports: %s\n",
		svc.Spec.Type, svc.Spec.ClusterIP, strings.Join(ports, ", "))
}

func (w *MultiResourceWatcher) onServiceUpdated(oldObj, newObj interface{}) {
	newSvc := newObj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", newSvc.Namespace, newSvc.Name)
	w.services[key] = newSvc
	fmt.Printf("[Service 업데이트] %s\n", key)
}

func (w *MultiResourceWatcher) onServiceDeleted(obj interface{}) {
	svc := obj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
	delete(w.services, key)
	fmt.Printf("[Service 삭제] %s\n", key)
}

// Node 이벤트 핸들러
func (w *MultiResourceWatcher) onNodeAdded(obj interface{}) {
	node := obj.(*corev1.Node)
	w.nodes[node.Name] = node

	ready := "NotReady"
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue {
			ready = "Ready"
			break
		}
	}

	fmt.Printf("[Node 추가] %s\n", node.Name)
	fmt.Printf("  상태: %s | OS: %s | Kernel: %s\n",
		ready, node.Status.NodeInfo.OSImage, node.Status.NodeInfo.KernelVersion)
}

func (w *MultiResourceWatcher) onNodeUpdated(oldObj, newObj interface{}) {
	newNode := newObj.(*corev1.Node)
	w.nodes[newNode.Name] = newNode
}

func (w *MultiResourceWatcher) onNodeDeleted(obj interface{}) {
	node := obj.(*corev1.Node)
	delete(w.nodes, node.Name)
	fmt.Printf("[Node 제거] %s\n", node.Name)
}

// Namespace 이벤트 핸들러
func (w *MultiResourceWatcher) onNamespaceAdded(obj interface{}) {
	ns := obj.(*corev1.Namespace)
	w.namespaces[ns.Name] = ns
	fmt.Printf("[Namespace 생성] %s (상태: %s)\n", ns.Name, ns.Status.Phase)
}

func (w *MultiResourceWatcher) onNamespaceUpdated(oldObj, newObj interface{}) {
	newNs := newObj.(*corev1.Namespace)
	w.namespaces[newNs.Name] = newNs
}

func (w *MultiResourceWatcher) onNamespaceDeleted(obj interface{}) {
	ns := obj.(*corev1.Namespace)
	delete(w.namespaces, ns.Name)
	fmt.Printf("[Namespace 삭제] %s\n", ns.Name)
}

func (w *MultiResourceWatcher) Start() error {
	fmt.Println("🔍 Multi-Resource Watcher 시작...")

	stopCh := make(chan struct{})
	defer close(stopCh)

	// Pod Watcher
	podLW := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).List(context.TODO(), options)
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).Watch(context.TODO(), options)
		},
	}
	_, podCtrl := cache.NewInformer(podLW, &corev1.Pod{}, time.Second*30,
		cache.ResourceEventHandlerFuncs{
			AddFunc: w.onPodAdded, UpdateFunc: w.onPodUpdated, DeleteFunc: w.onPodDeleted,
		})
	go podCtrl.Run(stopCh)

	// Service Watcher
	svcLW := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Services(metav1.NamespaceAll).List(context.TODO(), options)
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Services(metav1.NamespaceAll).Watch(context.TODO(), options)
		},
	}
	_, svcCtrl := cache.NewInformer(svcLW, &corev1.Service{}, time.Second*30,
		cache.ResourceEventHandlerFuncs{
			AddFunc: w.onServiceAdded, UpdateFunc: w.onServiceUpdated, DeleteFunc: w.onServiceDeleted,
		})
	go svcCtrl.Run(stopCh)

	// Node Watcher
	nodeLW := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Nodes().List(context.TODO(), options)
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Nodes().Watch(context.TODO(), options)
		},
	}
	_, nodeCtrl := cache.NewInformer(nodeLW, &corev1.Node{}, time.Second*30,
		cache.ResourceEventHandlerFuncs{
			AddFunc: w.onNodeAdded, UpdateFunc: w.onNodeUpdated, DeleteFunc: w.onNodeDeleted,
		})
	go nodeCtrl.Run(stopCh)

	// Namespace Watcher
	nsLW := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Namespaces().List(context.TODO(), options)
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Namespaces().Watch(context.TODO(), options)
		},
	}
	_, nsCtrl := cache.NewInformer(nsLW, &corev1.Namespace{}, time.Second*30,
		cache.ResourceEventHandlerFuncs{
			AddFunc: w.onNamespaceAdded, UpdateFunc: w.onNamespaceUpdated, DeleteFunc: w.onNamespaceDeleted,
		})
	go nsCtrl.Run(stopCh)

	fmt.Println("✅ 모든 리소스 감시 시작!")
	fmt.Println("   - Pod, Service, Node, Namespace 실시간 추적")
	fmt.Println("   - Ctrl+C로 종료")

	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				w.printStatus()
			case <-stopCh:
				return
			}
		}
	}()

	for {
		time.Sleep(time.Second)
	}
}

func (w *MultiResourceWatcher) printStatus() {
	fmt.Printf("\n%s\n", strings.Repeat("=", 60))
	fmt.Printf("📊 클러스터 현황 (%s)\n", time.Now().Format("15:04:05"))
	fmt.Printf("%s\n", strings.Repeat("=", 60))
	fmt.Printf("총 리소스: Pod %d | Service %d | Node %d | Namespace %d\n",
		len(w.pods), len(w.services), len(w.nodes), len(w.namespaces))

	if len(w.pods) > 0 {
		nsCount := make(map[string]int)
		statusCount := make(map[string]int)
		for _, pod := range w.pods {
			nsCount[pod.Namespace]++
			statusCount[string(pod.Status.Phase)]++
		}

		fmt.Printf("\nNamespace별 Pod:\n")
		for ns, count := range nsCount {
			fmt.Printf("  %s: %d개\n", ns, count)
		}

		fmt.Printf("\nPod 상태:\n")
		for status, count := range statusCount {
			fmt.Printf("  %s: %d개\n", status, count)
		}
	}
	fmt.Printf("%s\n\n", strings.Repeat("=", 60))
}

func main() {
	fmt.Println("🚀 Kubernetes Multi-Resource Watcher")
	fmt.Println("====================================")

	watcher, err := NewMultiResourceWatcher()
	if err != nil {
		log.Fatal("Watcher 생성 실패:", err)
	}

	if err := watcher.Start(); err != nil {
		log.Fatal("Watcher 시작 실패:", err)
	}
}
