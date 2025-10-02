package main

import (
	"context"       // 요청 컨텍스트 관리
	"fmt"           // 포맷된 출력
	"log"           // 에러 로깅
	"path/filepath" // 파일 경로 조작
	"strings"       // 문자열 처리
	"time"          // 시간 관련 기능

	// Kubernetes 핵심 API 타입들
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"

	// Kubernetes 클라이언트 라이브러리
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

// MultiResourceWatcher는 Kubernetes의 여러 리소스를 동시에 감시하는 구조체
type MultiResourceWatcher struct {
	client     *kubernetes.Clientset        // Kubernetes API 서버와 통신하는 클라이언트
	pods       map[string]*corev1.Pod       // Pod 저장소: "namespace/name" -> Pod 객체
	services   map[string]*corev1.Service   // Service 저장소
	nodes      map[string]*corev1.Node      // Node 저장소: "nodename" -> Node 객체
	namespaces map[string]*corev1.Namespace // Namespace 저장소
}

// newKubernetesClient는 Kubernetes 클러스터에 연결하는 클라이언트를 생성합니다
// 두 가지 방법을 시도합니다:
// 1. In-Cluster Config: Pod 내부에서 실행될 때 자동으로 제공되는 설정
// 2. Local Config: ~/.kube/config 파일 사용 (로컬 개발 환경)
func newKubernetesClient() (*kubernetes.Clientset, error) {
	var config *rest.Config
	var err error

	// 방법 1: Pod 내부에서 실행 중인지 확인
	// /var/run/secrets/kubernetes.io/serviceaccount/ 경로의 토큰과 인증서 사용
	config, err = rest.InClusterConfig()
	if err != nil {
		// 방법 2: 로컬 환경에서 실행 중 - kubeconfig 파일 사용
		home := homedir.HomeDir()
		kubeconfig := filepath.Join(home, ".kube", "config")

		// kubeconfig 파일에서 클러스터 정보, 인증서, 사용자 정보 읽기
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubernetes 설정을 찾을 수 없습니다: %v", err)
		}
	}

	// config를 사용해서 실제 클라이언트 생성
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("kubernetes 클라이언트 생성 실패: %v", err)
	}

	// 연결 테스트: 간단한 API 호출로 통신 가능 여부 확인
	// Limit:1로 하나의 네임스페이스만 요청해서 부담 최소화
	_, err = client.CoreV1().Namespaces().List(context.TODO(), metav1.ListOptions{Limit: 1})
	if err != nil {
		return nil, fmt.Errorf("kubernetes 서버 연결 실패: %v", err)
	}

	fmt.Println("✅ Kubernetes 클라이언트 연결 성공!")
	return client, nil
}

// NewMultiResourceWatcher는 새로운 Watcher 인스턴스를 생성합니다
func NewMultiResourceWatcher() (*MultiResourceWatcher, error) {
	// Kubernetes 클라이언트 생성
	client, err := newKubernetesClient()
	if err != nil {
		return nil, err
	}

	// 모든 리소스를 저장할 맵들을 초기화한 Watcher 반환
	return &MultiResourceWatcher{
		client:     client,
		pods:       make(map[string]*corev1.Pod),       // Pod 맵 초기화
		services:   make(map[string]*corev1.Service),   // Service 맵 초기화
		nodes:      make(map[string]*corev1.Node),      // Node 맵 초기화
		namespaces: make(map[string]*corev1.Namespace), // Namespace 맵 초기화
	}, nil
}

// ==================== Pod 이벤트 핸들러 ====================
// onPodAdded는 새로운 Pod가 생성될 때 호출됩니다
func (w *MultiResourceWatcher) onPodAdded(obj interface{}) {
	// interface{}를 실제 Pod 타입으로 변환 (타입 assertion)
	pod := obj.(*corev1.Pod)

	// Pod의 고유 키 생성: "namespace/name" 형식
	// Kubernetes에서 리소스는 네임스페이스 내에서만 고유하므로 둘 다 필요
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)

	// 맵에 Pod 저장 (메모리 캐시)
	w.pods[key] = pod

	// 사용자에게 알림 출력
	fmt.Printf("[Pod 생성] %s\n", key)
	fmt.Printf("  상태: %s | IP: %s | 노드: %s\n", pod.Status.Phase, pod.Status.PodIP, pod.Spec.NodeName)
}

// onPodUpdated는 기존 Pod가 수정될 때 호출됩니다
func (w *MultiResourceWatcher) onPodUpdated(oldObj, newObj interface{}) {
	newPod := newObj.(*corev1.Pod) // 새로운 상태의 Pod
	oldPod := oldObj.(*corev1.Pod) // 이전 상태의 Pod

	key := fmt.Sprintf("%s/%s", newPod.Namespace, newPod.Name)
	w.pods[key] = newPod // 맵을 새 정보로 업데이트

	// Phase(상태)가 실제로 변경된 경우만 출력 (너무 많은 업데이트 방지)
	// Pod는 매우 자주 업데이트되므로 모든 업데이트를 출력하면 로그가 넘침
	if oldPod.Status.Phase != newPod.Status.Phase {
		fmt.Printf("[Pod 상태변경] %s: %s -> %s\n", key, oldPod.Status.Phase, newPod.Status.Phase)
	}
}

// onPodDeleted는 Pod가 삭제될 때 호출됩니다
func (w *MultiResourceWatcher) onPodDeleted(obj interface{}) {
	pod := obj.(*corev1.Pod)
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)

	// 맵에서 제거 (메모리 해제)
	delete(w.pods, key)

	fmt.Printf("[Pod 삭제] %s\n", key)
}

// ==================== Service 이벤트 핸들러 ====================
// onServiceAdded는 새로운 Service가 생성될 때 호출됩니다
func (w *MultiResourceWatcher) onServiceAdded(obj interface{}) {
	svc := obj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
	w.services[key] = svc

	// Service의 포트 정보를 문자열 배열로 변환
	// 예: ["80:8080", "443:8443"]
	ports := []string{}
	for _, port := range svc.Spec.Ports {
		ports = append(ports, fmt.Sprintf("%d:%d", port.Port, port.TargetPort.IntVal))
	}

	fmt.Printf("[Service 생성] %s\n", key)
	fmt.Printf("  타입: %s | ClusterIP: %s | Ports: %s\n",
		svc.Spec.Type, svc.Spec.ClusterIP, strings.Join(ports, ", "))
}

// onServiceUpdated는 Service가 수정될 때 호출됩니다
func (w *MultiResourceWatcher) onServiceUpdated(oldObj, newObj interface{}) {
	newSvc := newObj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", newSvc.Namespace, newSvc.Name)
	w.services[key] = newSvc
	fmt.Printf("[Service 업데이트] %s\n", key)
}

// onServiceDeleted는 Service가 삭제될 때 호출됩니다
func (w *MultiResourceWatcher) onServiceDeleted(obj interface{}) {
	svc := obj.(*corev1.Service)
	key := fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
	delete(w.services, key)
	fmt.Printf("[Service 삭제] %s\n", key)
}

// ==================== Node 이벤트 핸들러 ====================
// onNodeAdded는 새로운 Node가 클러스터에 추가될 때 호출됩니다
func (w *MultiResourceWatcher) onNodeAdded(obj interface{}) {
	node := obj.(*corev1.Node)
	w.nodes[node.Name] = node // Node는 클러스터 전역에서 고유하므로 이름만 키로 사용

	// Node의 Ready 상태 확인
	// Conditions 배열을 순회하며 NodeReady 타입을 찾음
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

// onNodeUpdated는 Node 정보가 업데이트될 때 호출됩니다
// (리소스 사용량, 상태 변경 등)
func (w *MultiResourceWatcher) onNodeUpdated(oldObj, newObj interface{}) {
	newNode := newObj.(*corev1.Node)
	w.nodes[newNode.Name] = newNode
}

// onNodeDeleted는 Node가 클러스터에서 제거될 때 호출됩니다
func (w *MultiResourceWatcher) onNodeDeleted(obj interface{}) {
	node := obj.(*corev1.Node)
	delete(w.nodes, node.Name)
	fmt.Printf("[Node 제거] %s\n", node.Name)
}

// ==================== Namespace 이벤트 핸들러 ====================
// onNamespaceAdded는 새로운 Namespace가 생성될 때 호출됩니다
func (w *MultiResourceWatcher) onNamespaceAdded(obj interface{}) {
	ns := obj.(*corev1.Namespace)
	w.namespaces[ns.Name] = ns // Namespace도 클러스터 전역에서 고유
	fmt.Printf("[Namespace 생성] %s (상태: %s)\n", ns.Name, ns.Status.Phase)
}

// onNamespaceUpdated는 Namespace가 수정될 때 호출됩니다
func (w *MultiResourceWatcher) onNamespaceUpdated(oldObj, newObj interface{}) {
	newNs := newObj.(*corev1.Namespace)
	w.namespaces[newNs.Name] = newNs
}

// onNamespaceDeleted는 Namespace가 삭제될 때 호출됩니다
// Namespace가 삭제되면 그 안의 모든 리소스도 함께 삭제됩니다
func (w *MultiResourceWatcher) onNamespaceDeleted(obj interface{}) {
	ns := obj.(*corev1.Namespace)
	delete(w.namespaces, ns.Name)
	fmt.Printf("[Namespace 삭제] %s\n", ns.Name)
}

// Start는 모든 리소스 Watcher를 시작하고 실행 상태를 유지합니다
func (w *MultiResourceWatcher) Start() error {
	fmt.Println("🔍 Multi-Resource Watcher 시작...")

	// 모든 고루틴을 정지시키기 위한 채널
	// 이 채널이 닫히면 모든 Watcher가 종료됩니다
	stopCh := make(chan struct{})
	defer close(stopCh)

	// ==================== Pod Watcher 설정 ====================
	// ListWatch는 두 가지 기능을 제공합니다:
	// 1. List: 현재 존재하는 모든 Pod 목록 가져오기
	// 2. Watch: 실시간 변화 스트림 받기
	podLW := &cache.ListWatch{
		// ListFunc: HTTP GET /api/v1/pods 호출
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).List(context.TODO(), options)
		},
		// WatchFunc: HTTP GET /api/v1/pods?watch=true 호출 (스트리밍)
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).Watch(context.TODO(), options)
		},
	}

	// Informer 생성:
	// - ListWatcher로 초기 목록을 가져오고 지속적으로 변화 감시
	// - 30초마다 전체 목록을 다시 동기화 (resync period)
	// - 이벤트 핸들러를 통해 Add/Update/Delete 알림
	_, podCtrl := cache.NewInformer(
		podLW,          // ListWatcher
		&corev1.Pod{},  // 감시할 리소스 타입
		time.Second*30, // Resync 주기
		cache.ResourceEventHandlerFuncs{
			AddFunc:    w.onPodAdded,   // Pod 생성 시
			UpdateFunc: w.onPodUpdated, // Pod 업데이트 시
			DeleteFunc: w.onPodDeleted, // Pod 삭제 시
		})

	// 별도의 고루틴에서 Controller 실행
	// stopCh가 닫히면 종료됩니다
	go podCtrl.Run(stopCh)

	// ==================== Service Watcher 설정 ====================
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

	// ==================== Node Watcher 설정 ====================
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

	// ==================== Namespace Watcher 설정 ====================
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

	// 주기적으로 클러스터 상태를 요약해서 출력하는 고루틴
	go func() {
		ticker := time.NewTicker(60 * time.Second) // 60초마다 실행
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				w.printStatus() // 상태 출력
			case <-stopCh:
				return // 종료 신호 받으면 고루틴 종료
			}
		}
	}()

	// 메인 스레드는 무한 루프로 프로그램 유지
	// Ctrl+C를 누르면 OS 신호로 프로그램이 종료됩니다
	for {
		time.Sleep(time.Second)
	}
}

// printStatus는 현재 클러스터의 전체 상태를 요약해서 출력합니다
func (w *MultiResourceWatcher) printStatus() {
	fmt.Printf("\n%s\n", strings.Repeat("=", 60))
	fmt.Printf("📊 클러스터 현황 (%s)\n", time.Now().Format("15:04:05"))
	fmt.Printf("%s\n", strings.Repeat("=", 60))
	fmt.Printf("총 리소스: Pod %d | Service %d | Node %d | Namespace %d\n",
		len(w.pods), len(w.services), len(w.nodes), len(w.namespaces))

	// Pod가 있으면 추가 통계 출력
	if len(w.pods) > 0 {
		// 네임스페이스별 Pod 개수 계산
		nsCount := make(map[string]int)
		// Pod 상태별 개수 계산
		statusCount := make(map[string]int)

		// 모든 Pod를 순회하며 통계 수집
		for _, pod := range w.pods {
			nsCount[pod.Namespace]++                // 네임스페이스별 카운트 증가
			statusCount[string(pod.Status.Phase)]++ // 상태별 카운트 증가
		}

		// 네임스페이스별 통계 출력
		fmt.Printf("\nNamespace별 Pod:\n")
		for ns, count := range nsCount {
			fmt.Printf("  %s: %d개\n", ns, count)
		}

		// 상태별 통계 출력
		// 가능한 상태: Pending, Running, Succeeded, Failed, Unknown
		fmt.Printf("\nPod 상태:\n")
		for status, count := range statusCount {
			fmt.Printf("  %s: %d개\n", status, count)
		}
	}
	fmt.Printf("%s\n\n", strings.Repeat("=", 60))
}

// main은 프로그램의 진입점입니다
func main() {
	fmt.Println("🚀 Kubernetes Multi-Resource Watcher")
	fmt.Println("====================================")

	// Watcher 인스턴스 생성
	// 이 과정에서 Kubernetes 클라이언트 연결이 이루어집니다
	watcher, err := NewMultiResourceWatcher()
	if err != nil {
		log.Fatal("Watcher 생성 실패:", err)
	}

	// Watcher 시작
	// 이 함수는 무한 루프를 실행하므로 여기서 반환되지 않습니다
	// 프로그램은 Ctrl+C로 종료할 때까지 계속 실행됩니다
	if err := watcher.Start(); err != nil {
		log.Fatal("Watcher 시작 실패:", err)
	}
}
