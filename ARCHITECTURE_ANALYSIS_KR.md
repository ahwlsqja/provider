# Akash Provider 아키텍처 분석 리포트

## 목차
1. [개요](#개요)
2. [Kubernetes 아키텍처](#kubernetes-아키텍처)
3. [이벤트 기반 아키텍처](#이벤트-기반-아키텍처)
4. [매칭 및 입찰 시스템](#매칭-및-입찰-시스템)
5. [전체 플로우](#전체-플로우)

---

## 개요

Akash Provider는 블록체인 기반 분산 컴퓨팅 마켓플레이스에서 **컴퓨팅 리소스를 제공하는 Kubernetes 기반 데몬**입니다. 블록체인 이벤트를 수신하여 주문(Order)을 처리하고, 입찰(Bid)하며, 승인된 리스(Lease)에 대해 Kubernetes 클러스터에 워크로드를 배포합니다.

### 핵심 컴포넌트

```
Provider Service (service.go)
├── Balance Checker      # 계정 잔액 모니터링
├── Cluster Service      # K8s 클러스터 관리
├── Bid Engine Service   # 입찰 엔진
└── Manifest Service     # 배포 매니페스트 관리
```

---

## Kubernetes 아키텍처

### 1. K8s 클라이언트 구조

**위치**: `/home/user/provider/cluster/kube/client.go`

```go
type client struct {
    ctx               context.Context
    kc                kubernetes.Interface      // 표준 K8s 클라이언트
    ac                akashclient.Interface     // Akash CRD 클라이언트
    ns                string                     // 네임스페이스
    log               log.Logger
    kubeContentConfig *restclient.Config
}
```

#### 주요 기능:
- **배포 관리**: Deployment와 StatefulSet을 통한 워크로드 관리
- **네트워크**: Service, Ingress, NetworkPolicy 관리
- **스토리지**: Persistent Volume 지원
- **커스텀 리소스**: Akash CRD (Manifest, ProviderHost) 관리

### 2. K8s 리소스 빌더 패턴

**위치**: `/home/user/provider/cluster/kube/builder/`

모든 K8s 리소스는 Builder 패턴으로 생성됩니다:

```
Builder Components:
├── builder.go           # 메인 빌더 (레이블, 셀렉터)
├── deployment.go        # Deployment 리소스
├── statefulset.go       # StatefulSet 리소스 (persistent storage용)
├── service.go           # Service 리소스 (로컬/글로벌)
├── namespace.go         # Namespace (리스별 격리)
├── netpol.go           # NetworkPolicy (보안)
└── workload.go          # 공통 워크로드 추상화
```

### 3. 리소스 라벨링 시스템

모든 K8s 리소스는 Akash 전용 라벨로 태깅됩니다:

```yaml
labels:
  akash.network/lease.id.owner: "<owner-address>"
  akash.network/lease.id.dseq: "<deployment-sequence>"
  akash.network/lease.id.gseq: "<group-sequence>"
  akash.network/lease.id.oseq: "<order-sequence>"
  akash.network/lease.id.provider: "<provider-address>"
  akash.network/manifest.version: "<version-hash>"
  akash.network/manifest.service: "<service-name>"
```

이를 통해:
- 리스별 리소스 격리 및 조회
- 자동 정리 및 가비지 컬렉션
- 모니터링 및 디버깅

### 4. 네임스페이스 전략

**리스당 하나의 네임스페이스**를 생성합니다:

```go
// 네임스페이스 이름 생성 규칙
func LidNS(lid mtypes.LeaseID) string {
    return fmt.Sprintf("%s-%d-%d-%d",
        lid.Owner,
        lid.DSeq,
        lid.GSeq,
        lid.OSeq)
}
```

장점:
- 완전한 리소스 격리
- 네트워크 정책 적용 용이
- 리스 종료 시 네임스페이스 삭제로 간단한 정리

### 5. K8s 배포 프로세스

**위치**: `/home/user/provider/cluster/kube/client.go:325` (`Deploy` 메서드)

```go
func (c *client) Deploy(ctx context.Context, deployment ctypes.IDeployment) error {
    // 1. 설정 검증
    // 2. 매니페스트 CRD 생성/업데이트
    // 3. 네임스페이스 생성
    // 4. 네트워크 정책 적용
    // 5. 각 서비스별:
    //    - Credentials (Secret)
    //    - StatefulSet 또는 Deployment
    //    - Local Service
    //    - Global Service (외부 노출)
    // 6. 롤백 메커니즘 (실패 시)
}
```

**에러 복구 전략**:
- `previousObj` 구조체로 이전 상태 추적
- 실패 시 `recover()` 메서드로 자동 롤백
- 트랜잭션과 유사한 원자성 보장

### 6. K8s Operators

**위치**: `/home/user/provider/operator/`

3개의 커스텀 Operator가 실행됩니다:

#### a) Hostname Operator
- **역할**: Ingress 호스트네임 관리
- **CRD**: ProviderHost
- **기능**: 서비스 디스커버리, DNS 매핑

#### b) Inventory Operator
- **역할**: 클러스터 리소스 인벤토리 추적
- **지원**: Ceph, Rancher, 노드 디스커버리
- **기능**: 사용 가능한 CPU, 메모리, 스토리지 실시간 모니터링

#### c) IP Operator
- **역할**: IP 주소 할당 (MetalLB 통합)
- **기능**: Leased IP 관리

### 7. 워크로드 유형 선택 로직

```go
// Persistent storage가 필요한 경우 StatefulSet 사용
persistent := false
for _, storage := range service.Resources.Storage {
    attrVal := storage.Attributes.Find(sdl.StorageAttributePersistent)
    if persistent, _ = attrVal.AsBool(); persistent {
        svc.statefulSet = builder.BuildStatefulSet(workload)
        break
    }
}

// 그 외에는 Deployment 사용
if !persistent {
    svc.deployment = builder.NewDeployment(workload)
}
```

---

## 이벤트 기반 아키텍처

### 1. 이벤트 정의

**위치**: `/home/user/provider/event/events.go`

```go
// 핵심 이벤트들
type LeaseWon struct {
    LeaseID mtypes.LeaseID
    Group   *dtypes.Group
    Price   sdk.DecCoin
}

type ManifestReceived struct {
    LeaseID    mtypes.LeaseID
    Manifest   *mani.Manifest
    Deployment *dtypes.QueryDeploymentResponse
    Group      *dtypes.Group
}

type ClusterDeployment struct {
    LeaseID mtypes.LeaseID
    Group   *mani.Group
    Status  ClusterDeploymentStatus  // "deployed", "pending", "updated"
}

type LeaseAddFundsMonitor struct {
    LeaseID    mtypes.LeaseID
    IsNewLease bool
}
```

### 2. PubSub 토픽 시스템

**위치**: `/home/user/provider/types/types.go`

```go
const (
    PubSubTopicLeasesStatus    = "leases-status"
    PubSubTopicProviderStatus  = "provider-status"
    PubSubTopicClusterStatus   = "cluster-status"
    PubSubTopicBidengineStatus = "bidengine-status"
    PubSubTopicManifestStatus  = "manifest-status"
    PubSubTopicInventoryStatus = "inventory-status"
)
```

### 3. 이벤트 버스 구조

**구현**: `github.com/troian/pubsub` 라이브러리 사용

```go
// 서비스들은 공유 버스를 통해 통신
type service struct {
    bus pubsub.Bus          // 이벤트 발행
    sub pubsub.Subscriber   // 이벤트 구독
}

// 이벤트 구독
events := bus.Sub(
    ptypes.PubSubTopicClusterStatus,
    ptypes.PubSubTopicBidengineStatus,
    ptypes.PubSubTopicManifestStatus,
)

// 이벤트 발행 (상태 유지 옵션)
bus.Pub(status,
    []string{ptypes.PubSubTopicProviderStatus},
    tpubsub.WithRetain())  // 최신 상태 보존
```

### 4. 서비스별 이벤트 처리

#### Provider Service (`/home/user/provider/service.go:293`)

```go
func (s *service) statusRun() {
    events := bus.Sub(
        ptypes.PubSubTopicClusterStatus,
        ptypes.PubSubTopicBidengineStatus,
        ptypes.PubSubTopicManifestStatus,
    )

    for {
        select {
        case evt := <-events:
            switch obj := evt.(type) {
            case provider.ClusterStatus:
                status.Cluster = &obj
            case provider.BidEngineStatus:
                status.BidEngine = &obj
            case provider.ManifestStatus:
                status.Manifest = &obj
            }
            // 집계된 상태 발행
            bus.Pub(status, []string{ptypes.PubSubTopicProviderStatus})
        }
    }
}
```

#### Bid Engine Service (`/home/user/provider/bidengine/service.go:279`)

```go
func (s *service) run() {
    for {
        select {
        case ev := <-s.sub.Events():
            switch ev := ev.(type) {
            case *mtypes.EventOrderCreated:
                // 새 주문 감지 → Order 객체 생성
                order := newOrder(s, ev.ID, s.cfg, s.pass, false)
                s.orders[key] = order
            }
        case order := <-s.drainch:
            // 주문 처리 완료
            delete(s.orders, key)
        }
    }
}
```

#### Cluster Service (`/home/user/provider/cluster/service.go:349`)

```go
func (s *service) run() {
    for {
        select {
        case ev := <-s.sub.Events():
            switch ev := ev.(type) {
            case event.ManifestReceived:
                // 매니페스트 수신 → 배포 시작
                deployment := &ctypes.Deployment{
                    Lid:     ev.LeaseID,
                    MGroup:  mgroup,
                    CParams: reservation.ClusterParams(),
                }
                s.managers[key] = newDeploymentManager(s, deployment, true)

            case *mtypes.EventLeaseClosed:
                // 리스 종료 → 정리
                s.teardownLease(ev.ID)
            }
        }
    }
}
```

#### Manifest Service (`/home/user/provider/manifest/service.go:254`)

```go
func (s *service) run() {
    for {
        select {
        case ev := <-s.sub.Events():
            switch ev := ev.(type) {
            case event.LeaseWon:
                // 리스 획득 → Manager 생성
                s.handleLease(ev, true)

            case *dtypes.EventDeploymentUpdated:
                // 배포 업데이트
                manager.handleUpdate(ev.Hash)

            case *dtypes.EventDeploymentClosed:
                // 배포 종료
                manager.stop()
            }
        case req := <-s.mreqch:
            // 매니페스트 제출 요청
            manager := s.ensureManager(req.value.Deployment)
            manager.handleManifest(req)
        }
    }
}
```

### 5. 이벤트 플로우 다이어그램

```
블록체인 이벤트
    │
    ▼
┌─────────────────────────────────────┐
│  EventOrderCreated                   │
│  (새로운 주문 감지)                    │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  Bid Engine Service                  │
│  - 주문 검증                          │
│  - 리소스 예약                        │
│  - 가격 계산                          │
│  - 입찰 제출                          │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  EventLeaseCreated                   │
│  (입찰 승인)                          │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  LeaseWon Event 발행                 │
│  (내부 이벤트)                        │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  Manifest Service                    │
│  - 리스 대기                          │
│  - 매니페스트 수신                    │
│  - LeaseID와 Manifest 매칭            │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ManifestReceived Event 발행         │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  Cluster Service                     │
│  - Deployment Manager 생성            │
│  - K8s 리소스 빌드                    │
│  - 클러스터 배포                      │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ClusterDeployment Status 발행       │
│  (deployed, pending, updated)        │
└─────────────────────────────────────┘
```

---

## 매칭 및 입찰 시스템

### 1. Order 처리 메커니즘

**위치**: `/home/user/provider/bidengine/order.go`

각 Order는 독립적인 goroutine에서 처리됩니다:

```go
type order struct {
    orderID mtypes.OrderID
    cfg     Config
    session session.Session
    cluster cluster.Cluster
    bus     pubsub.Bus
    sub     pubsub.Subscriber
    log     log.Logger
    lc      lifecycle.Lifecycle
}
```

### 2. 입찰 상태 머신

**위치**: `/home/user/provider/bidengine/order.go:157` (`run` 메서드)

```
START
  │
  ├─► [1] Group 정보 가져오기 (블록체인에서)
  │
  ├─► [2] 입찰 가능 여부 확인 (shouldBid)
  │       ├─ Provider 속성 매칭 확인
  │       ├─ Order 속성 요구사항 확인
  │       ├─ 서명 요구사항 검증
  │       └─ 볼륨 제한 확인
  │
  ├─► [3] 클러스터 리소스 예약 (Reserve)
  │
  ├─► [4] 가격 계산 (Pricing Strategy)
  │       ├─ CPU, Memory, Storage, Endpoint 비용 합산
  │       └─ Max Price와 비교
  │
  ├─► [5] 입찰 제출 (MsgCreateBid)
  │
  └─► [6] 결과 대기
        ├─ EventLeaseCreated → 승인 (LeaseWon 발행)
        ├─ EventOrderClosed → 주문 종료
        ├─ EventBidClosed → 입찰 취소
        └─ Timeout → 입찰 닫기
```

### 3. shouldBid 검증 로직

**위치**: `/home/user/provider/bidengine/order.go:495`

```go
func (o *order) shouldBid(group *dtypes.Group) (bool, error) {
    // 1. Provider 속성 매칭
    if !group.GroupSpec.MatchAttributes(o.session.Provider().Attributes) {
        return false, nil
    }

    // 2. Order 요구사항 확인
    if !o.cfg.Attributes.SubsetOf(group.GroupSpec.Requirements.Attributes) {
        return false, nil
    }

    // 3. Provider 기능 확인 (GPU, Storage 클래스 등)
    attr, err := o.pass.GetAttributes()
    if !group.GroupSpec.MatchResourcesRequirements(attr) {
        return false, nil
    }

    // 4. 볼륨 개수 제한
    for _, resources := range group.GroupSpec.GetResourceUnits() {
        if len(resources.Storage) > o.cfg.MaxGroupVolumes {
            return false, nil
        }
    }

    // 5. 서명 요구사항 (Auditor Signatures)
    signatureRequirements := group.GroupSpec.Requirements.SignedBy
    if signatureRequirements.Size() != 0 {
        // Auditor 서명 검증 로직
        ...
    }

    // 6. GroupSpec 기본 검증
    if err := group.GroupSpec.ValidateBasic(); err != nil {
        return false, nil
    }

    return true, nil
}
```

### 4. 가격 계산 전략

**위치**: `/home/user/provider/bidengine/pricing.go`

#### Scale-based Pricing (기본)

```go
type scalePricing struct {
    cpuScale      decimal.Decimal
    memoryScale   decimal.Decimal
    storageScale  Storage  // 스토리지 클래스별 가격
    endpointScale decimal.Decimal
    ipScale       decimal.Decimal
}

func (fp scalePricing) CalculatePrice(req Request) (sdk.DecCoin, error) {
    cpuTotal := decimal.NewFromInt(0)
    memoryTotal := decimal.NewFromInt(0)
    storageTotal := make(Storage)
    endpointTotal := decimal.NewFromInt(0)
    ipTotal := decimal.NewFromInt(0)

    // 모든 리소스 그룹에 대해 합산
    for _, group := range req.GSpec.Resources {
        groupCount := decimal.NewFromInt(int64(group.Count))

        // CPU 비용
        cpuQuantity := decimal.NewFromBigInt(group.CPU.Units.Val.BigInt(), 0)
        cpuTotal = cpuTotal.Add(cpuQuantity.Mul(groupCount))

        // 메모리 비용
        memoryQuantity := decimal.NewFromBigInt(group.Memory.Quantity.Val.BigInt(), 0)
        memoryTotal = memoryTotal.Add(memoryQuantity.Mul(groupCount))

        // 스토리지 비용 (클래스별)
        for _, storage := range group.Storage {
            storageClass := determineStorageClass(storage)
            storageQuantity := decimal.NewFromBigInt(storage.Quantity.Val.BigInt(), 0)
            storageTotal[storageClass] = storageTotal[storageClass].Add(
                storageQuantity.Mul(groupCount))
        }

        // 엔드포인트 비용
        endpointQuantity := decimal.NewFromInt(int64(len(group.Endpoints)))
        endpointTotal = endpointTotal.Add(endpointQuantity)
    }

    // 스케일 적용
    cpuTotal = cpuTotal.Mul(fp.cpuScale)
    memoryTotal = memoryTotal.Div(mebibytes).Mul(fp.memoryScale)
    for class := range storageTotal {
        storageTotal[class] = storageTotal[class].Div(mebibytes).Mul(fp.storageScale[class])
    }
    endpointTotal = endpointTotal.Mul(fp.endpointScale)
    ipTotal = ipTotal.Mul(fp.ipScale)

    // 총 비용 계산
    totalCost := cpuTotal.Add(memoryTotal).Add(endpointTotal).Add(ipTotal)
    for _, cost := range storageTotal {
        totalCost = totalCost.Add(cost)
    }

    // MaxPrice 검증은 order.go에서 수행
    return sdk.NewDecCoinFromDec(denom, totalCost), nil
}
```

#### 설정 가능한 가격 파라미터:

```bash
--bid-price-cpu-scale           # CPU 단위당 가격
--bid-price-memory-scale        # 메모리(Mi) 단위당 가격
--bid-price-storage-scale       # 스토리지 클래스별 가격
--bid-price-endpoint-scale      # 엔드포인트당 가격
--bid-price-script-path         # 커스텀 가격 계산 스크립트
```

### 5. 리소스 예약 시스템

**위치**: `/home/user/provider/cluster/service.go:228`

```go
func (s *service) Reserve(order mtypes.OrderID, resources dtypes.ResourceGroup) (ctypes.Reservation, error) {
    return s.inventory.reserve(order, resources)
}
```

Inventory Service가 리소스 예약을 관리:
- **Available Resources 추적**: 실시간 클러스터 용량
- **Overcommit 지원**: 설정 가능한 오버커밋 비율
- **Reservation Lifecycle**:
  - Reserve → 입찰 시
  - Unreserve → 입찰 실패/리스 종료 시
  - 자동 만료 메커니즘

### 6. 입찰 타임아웃

```go
func (o *order) getBidTimeout() <-chan time.Time {
    if o.cfg.BidTimeout > time.Duration(0) {
        return time.After(o.cfg.BidTimeout)
    }
    return nil
}

// 메인 루프에서
select {
case <-bidTimeout:
    // 타임아웃 발생 → 입찰 닫기
    o.log.Info("bid timeout, closing bid")
    break loop
}
```

설정:
```bash
--bid-timeout duration  # 기본값: 5m
```

### 7. Order Fetcher (자동 복구)

**위치**: `/home/user/provider/bidengine/service.go:172`

Provider 재시작 시 기존 입찰을 자동으로 복구:

```go
func (s *service) ordersFetcher(ctx context.Context, aqc sclient.QueryClient) error {
    // 페이지네이션으로 모든 Open 주문 조회
    for {
        resp, err := aqc.Market().Orders(ctx, &mvbeta.QueryOrdersRequest{
            Filters: mvbeta.OrderFilters{
                State: mvbeta.OrderOpen.String(),  // Open 상태만
            },
            Pagination: preq,
        })

        // 각 주문에 대해 Order 객체 생성
        for _, order := range resp.Orders {
            order := newOrder(s, order.ID, s.cfg, s.pass, true) // checkForExistingBid=true
            s.orders[key] = order
        }

        // 다음 페이지로
        if resp.Pagination == nil || len(resp.Pagination.NextKey) == 0 {
            break
        }
    }
}
```

복구 로직:
1. 기존 입찰 확인 (`queryBidCh`)
2. 입찰이 존재하고 유효하면 상태 복원
3. 타임아웃 확인 (stale bid 감지)
4. 리소스 예약 복구

---

## 전체 플로우

### 시나리오: 새 주문부터 배포까지

```
[블록체인]
    │
    │ EventOrderCreated
    ▼
[Bid Engine Service]
    │
    ├─► ordersFetcher가 주문 감지
    │
    ├─► newOrder() 생성
    │       │
    │       ├─► Group 정보 가져오기 (RPC)
    │       │
    │       ├─► shouldBid() 검증
    │       │    ├─ 속성 매칭 ✓
    │       │    ├─ 서명 검증 ✓
    │       │    └─ 볼륨 제한 ✓
    │       │
    │       ├─► cluster.Reserve() 호출
    │       │    │
    │       │    └─► [Inventory Service]
    │       │         ├─ 사용 가능 리소스 확인
    │       │         ├─ 오버커밋 계산
    │       │         └─ Reservation 객체 반환
    │       │
    │       ├─► CalculatePrice()
    │       │    ├─ CPU: 100m × scale
    │       │    ├─ Memory: 512Mi × scale
    │       │    ├─ Storage: 1Gi × scale[class]
    │       │    ├─ Endpoint: 1 × scale
    │       │    └─ Total: 150 uakt/block
    │       │
    │       ├─► MaxPrice 검증 (150 < 200 ✓)
    │       │
    │       └─► MsgCreateBid 제출
    │               │
    │               └─► [블록체인]
    │
    │ EventLeaseCreated (Provider 승인!)
    ▼
[Bid Engine Order]
    │
    ├─► LeaseWon 이벤트 발행
    │       LeaseID: owner/100/1/1
    │       Group: {...}
    │       Price: 150uakt
    │
    └─► 종료 (리소스 예약 유지)

[Manifest Service] (LeaseWon 구독)
    │
    ├─► handleLease()
    │    ├─ Manager 생성
    │    └─ Watchdog 시작 (매니페스트 대기)
    │
    │ (사용자가 매니페스트 제출)
    │
    ├─► Submit() 요청
    │    ├─ Manager에게 전달
    │    └─ Watchdog 취소
    │
    └─► ManifestReceived 이벤트 발행
            LeaseID: owner/100/1/1
            Manifest: [...]
            Group: {...}

[Cluster Service] (ManifestReceived 구독)
    │
    ├─► inventory.lookup() (예약된 리소스 찾기)
    │
    ├─► Deployment 객체 생성
    │    LeaseID: owner/100/1/1
    │    ManifestGroup: {Services: [web, api]}
    │    ClusterParams: {storage classes, etc}
    │
    └─► newDeploymentManager()
            │
            └─► [K8s Client] Deploy()
                    │
                    ├─► 1. Manifest CRD 생성
                    │    apiVersion: akash.network/v2beta2
                    │    kind: Manifest
                    │    metadata:
                    │      name: owner-100-1-1
                    │      namespace: akash-services
                    │
                    ├─► 2. Namespace 생성
                    │    name: owner-100-1-1
                    │    labels: {akash.network/...}
                    │
                    ├─► 3. NetworkPolicy 적용
                    │    - 네임스페이스 격리
                    │    - 서비스 간 통신 규칙
                    │
                    ├─► 4. 각 서비스별 리소스 생성
                    │
                    │    [Service: web]
                    │    ├─► Secret (credentials)
                    │    ├─► Deployment
                    │    │    replicas: 2
                    │    │    containers:
                    │    │      - image: nginx
                    │    │        resources:
                    │    │          cpu: 100m
                    │    │          memory: 512Mi
                    │    ├─► Service (ClusterIP)
                    │    │    ports: [80]
                    │    └─► Service (NodePort/LoadBalancer)
                    │         ports: [80:30080]
                    │         type: NodePort
                    │
                    │    [Service: api]
                    │    ├─► StatefulSet (persistent=true)
                    │    │    replicas: 1
                    │    │    volumeClaimTemplates:
                    │    │      - storage: 1Gi
                    │    │        storageClass: beta1
                    │    └─► Services...
                    │
                    └─► 5. ProviderHost CRD (Ingress)
                         hostname: web.example.com
                         serviceName: web
                         externalPort: 80

[K8s 클러스터]
    │
    ├─► Deployment Controller
    │    └─► ReplicaSet 생성
    │         └─► Pods 생성
    │
    ├─► StatefulSet Controller
    │    └─► PVC 생성
    │         └─► Pods 생성 (순차적)
    │
    ├─► Service Controller
    │    └─► Endpoints 업데이트
    │
    └─► Ingress Controller
         └─► 외부 접근 라우팅

[Deployment Manager] (상태 모니터링)
    │
    ├─► K8s Watch API
    │    ├─ Deployment Status
    │    ├─ Pod Events
    │    └─ Service Status
    │
    └─► ClusterDeployment 이벤트 발행
         Status: "deployed"
         Available Replicas: 2/2

[완료!]
```

### 리스 종료 플로우

```
[블록체인]
    │
    │ EventLeaseClosed
    ▼
[Cluster Service]
    │
    ├─► teardownLease()
    │    │
    │    └─► [Deployment Manager]
    │         │
    │         ├─► K8s Client.TeardownLease()
    │         │    ├─ Namespace 삭제
    │         │    │  └─ 모든 리소스 자동 삭제
    │         │    │     (Deployments, Services, Pods, etc)
    │         │    └─ Manifest CRD 삭제
    │         │
    │         └─► inventory.unreserve()
    │              └─ 리소스 반환
    │
    └─► LeaseRemoveFundsMonitor 발행
```

---

## 요약

### K8s 구성의 핵심 특징

1. **리스별 격리**: 각 리스는 독립된 네임스페이스에서 실행
2. **CRD 기반 관리**: Manifest, ProviderHost 등 커스텀 리소스로 상태 관리
3. **빌더 패턴**: 모든 K8s 리소스는 일관된 빌더로 생성
4. **라벨 기반 추적**: Akash 전용 라벨로 모든 리소스 태깅
5. **트랜잭션 보장**: 배포 실패 시 자동 롤백

### 이벤트 기반 아키텍처의 장점

1. **느슨한 결합**: 서비스 간 직접 의존성 없음
2. **확장성**: 새 서비스 추가가 용이
3. **복원력**: 이벤트 재처리로 장애 복구
4. **상태 동기화**: Retain 옵션으로 최신 상태 유지
5. **비동기 처리**: 블로킹 없는 병렬 처리

### 매칭 시스템의 정교함

1. **다단계 검증**: 속성, 리소스, 서명, 가격 등 종합 평가
2. **유연한 가격 책정**: Scale-based, Script-based, Random 지원
3. **리소스 예약**: 입찰 전 실제 용량 확인
4. **자동 복구**: 재시작 후 기존 입찰 상태 복원
5. **타임아웃 관리**: 장시간 미처리 입찰 자동 정리

이 시스템은 **분산 컴퓨팅 마켓플레이스의 복잡성을 Kubernetes의 선언적 API와 이벤트 기반 아키텍처로 우아하게 해결**하고 있습니다.
