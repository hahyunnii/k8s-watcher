package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"time"

	// Kubernetes에서 Pod 정보를 가져오기 위한 패키지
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

// 🏗️ 우리의 간단한 Watcher 구조체
type SimpleWatcher struct {
	// Kubernetes와 통신하는 클라이언트
	client *kubernetes.Clientset

	// Pod들을 저장할 간단한 맵 (Pod 이름 -> Pod 정보)
	pods map[string]*corev1.Pod
}

// 🔧 Kubernetes 클라이언트 만들기 (함수명 변경으로 중복 해결)
func newKubernetesClient() (*kubernetes.Clientset, error) {
	var config *rest.Config
	var err error

	// 1️⃣ 먼저 클러스터 내부에서 실행되는지 확인 (Pod 안에서 실행될 때)
	config, err = rest.InClusterConfig()
	if err != nil {
		// 2️⃣ 로컬 컴퓨터에서 실행될 때는 ~/.kube/config 파일 사용
		home := homedir.HomeDir()
		kubeconfig := filepath.Join(home, ".kube", "config")

		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubernetes 설정을 찾을 수 없습니다: %v", err)
		}
	}

	// 3️⃣ 클라이언트 생성
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("kubernetes 클라이언트 생성 실패: %v", err)
	}

	// 4️⃣ 연결 테스트
	_, err = client.CoreV1().Namespaces().List(context.TODO(), metav1.ListOptions{Limit: 1})
	if err != nil {
		return nil, fmt.Errorf("kubernetes 서버 연결 실패: %v", err)
	}

	fmt.Println("✅ Kubernetes 클라이언트 연결 성공!")
	return client, nil
}

// 🆕 새로운 Watcher 만들기
func NewSimpleWatcher() (*SimpleWatcher, error) {
	client, err := newKubernetesClient()
	if err != nil {
		return nil, err
	}

	return &SimpleWatcher{
		client: client,
		pods:   make(map[string]*corev1.Pod),
	}, nil
}

// 📊 Pod가 새로 만들어졌을 때 실행되는 함수
func (w *SimpleWatcher) onPodAdded(obj interface{}) {
	// Kubernetes에서 받은 정보를 Pod 타입으로 변환
	pod := obj.(*corev1.Pod)

	// Pod를 우리 맵에 저장 (키: namespace/이름)
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	w.pods[key] = pod

	// 콘솔에 출력
	fmt.Printf("🆕 새 Pod 발견! %s (상태: %s)\n", key, pod.Status.Phase)

	// Pod의 기본 정보 출력
	w.printPodInfo(pod)
}

// 🔄 Pod가 업데이트될 때 실행되는 함수
func (w *SimpleWatcher) onPodUpdated(oldObj, newObj interface{}) {
	// 새로운 Pod 정보
	newPod := newObj.(*corev1.Pod)
	oldPod := oldObj.(*corev1.Pod)

	// Pod를 우리 맵에서 업데이트
	key := fmt.Sprintf("%s/%s", newPod.Namespace, newPod.Name)
	w.pods[key] = newPod

	// 상태가 바뀌었을 때만 출력 (너무 많은 업데이트 방지)
	if oldPod.Status.Phase != newPod.Status.Phase {
		fmt.Printf("🔄 Pod 상태 변경! %s (%s -> %s)\n",
			key, oldPod.Status.Phase, newPod.Status.Phase)
	}
}

// ❌ Pod가 삭제될 때 실행되는 함수
func (w *SimpleWatcher) onPodDeleted(obj interface{}) {
	pod := obj.(*corev1.Pod)

	// Pod를 우리 맵에서 제거
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	delete(w.pods, key)

	fmt.Printf("❌ Pod 삭제됨! %s\n", key)
}

// 📄 Pod 정보를 이쁘게 출력하는 함수
func (w *SimpleWatcher) printPodInfo(pod *corev1.Pod) {
	fmt.Printf("   📋 정보:\n")
	fmt.Printf("      네임스페이스: %s\n", pod.Namespace)
	fmt.Printf("      IP 주소: %s\n", pod.Status.PodIP)
	fmt.Printf("      실행 노드: %s\n", pod.Spec.NodeName)

	// Pod 안의 컨테이너들 출력
	fmt.Printf("      컨테이너들: ")
	for i, container := range pod.Spec.Containers {
		if i > 0 {
			fmt.Printf(", ")
		}
		fmt.Printf("%s", container.Name)
	}
	fmt.Printf("\n")

	// Pod의 라벨들 출력 (있으면)
	if len(pod.Labels) > 0 {
		fmt.Printf("      라벨들: ")
		for key, value := range pod.Labels {
			fmt.Printf("%s=%s ", key, value)
		}
		fmt.Printf("\n")
	}
	fmt.Printf("\n")
}

// 🚀 Watcher 시작하기
func (w *SimpleWatcher) Start() error {
	fmt.Println("🔍 Pod Watcher 시작합니다...")

	// 안전한 ListWatcher 생성
	listWatcher := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).List(context.TODO(), options)
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return w.client.CoreV1().Pods(metav1.NamespaceAll).Watch(context.TODO(), options)
		},
	}

	// 2️⃣ 실제로 Pod 변화를 감시하는 Informer 만들기
	_, controller := cache.NewInformer(
		listWatcher,    // 위에서 만든 ListWatcher
		&corev1.Pod{},  // Pod 타입
		time.Second*30, // 30초마다 전체 목록 다시 확인
		cache.ResourceEventHandlerFuncs{
			// 이벤트가 발생했을 때 실행할 함수들
			AddFunc:    w.onPodAdded,   // Pod 추가
			UpdateFunc: w.onPodUpdated, // Pod 업데이트
			DeleteFunc: w.onPodDeleted, // Pod 삭제
		},
	)

	// 3️⃣ Controller 시작 (백그라운드에서 계속 실행)
	stopCh := make(chan struct{})
	defer close(stopCh)

	go controller.Run(stopCh)

	fmt.Println("✅ Watcher가 실행 중입니다. Pod 변화를 감시하고 있어요!")
	fmt.Println("   Ctrl+C를 눌러서 종료하세요.")

	// 주기적 상태 출력을 위한 고루틴 시작
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				w.printCurrentStatus()
			case <-stopCh:
				return
			}
		}
	}()

	// 무한 루프로 계속 실행
	for {
		time.Sleep(time.Second)
	}
}

// 📊 현재 상태 출력하기
func (w *SimpleWatcher) printCurrentStatus() {
	fmt.Printf("\n📊 현재 상태 (%s)\n", time.Now().Format("15:04:05"))
	fmt.Printf("================================\n")
	fmt.Printf("총 Pod 개수: %d개\n", len(w.pods))

	// 네임스페이스별로 Pod 개수 세기
	namespaceCount := make(map[string]int)
	statusCount := make(map[string]int)

	for _, pod := range w.pods {
		namespaceCount[pod.Namespace]++
		statusCount[string(pod.Status.Phase)]++
	}

	// 네임스페이스별 출력
	fmt.Printf("\n📁 네임스페이스별 Pod:\n")
	for namespace, count := range namespaceCount {
		fmt.Printf("   %s: %d개\n", namespace, count)
	}

	// 상태별 출력
	fmt.Printf("\n📈 상태별 Pod:\n")
	for status, count := range statusCount {
		fmt.Printf("   %s: %d개\n", status, count)
	}
	fmt.Printf("\n")
}

// 🌟 메인 함수
func main() {
	fmt.Println("🚀 간단한 Kubernetes Pod Watcher")
	fmt.Println("================================")

	// 1️⃣ Watcher 만들기
	watcher, err := NewSimpleWatcher()
	if err != nil {
		log.Fatal("❌ Watcher 생성 실패:", err)
	}

	// 2️⃣ Watcher 시작 (여기서 프로그램이 계속 실행됨)
	if err := watcher.Start(); err != nil {
		log.Fatal("❌ Watcher 시작 실패:", err)
	}
}
