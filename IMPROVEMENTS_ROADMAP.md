# DataExtraction: Improvements Roadmap

**Last Updated:** 2026-12-17  
**Prioritization Method:** Impact × Feasibility × Risk mitigation

---

## Executive Summary

This project has strong fundamentals but requires 15-20 targeted improvements across operations, security, product clarity, and testing before production scale-out.

**Quick Priority Summary:**
1. **High Impact + Quick Win** (Do First): Observability, Health Checks, Workflow Signals
2. **High Impact + Medium Effort** (Q1): Durable Auth, RBAC, Operational Runbooks
3. **High Impact + High Effort** (Q2): Search Architecture, Cost Modeling, Multi-tenancy
4. **Medium Impact + Quick** (Backlog): Better error messages, performance baselines

---

## Tier 1: Critical Path (Do in Next Sprint)

### 1. **Health Checks & Automated Alerts** ⚠️ URGENT
**Problem:** Scrapers can silently fail or stale without alerting ops teams.

**Current State:**
- DLQReplayWorkflow exists but not integrated with alerting
- No "last_successful_run" timestamps
- AlertAgent exists but no Slack/Sentry integration documented

**Improvements Needed:**

```python
# packages/infrastructure/health_checks.py (NEW FILE)
class ScraperHealthMonitor:
    """Real-time scraper freshness tracking"""
    
    def __init__(self, db: Database):
        self.db = db
        self.thresholds = {
            'federal_registries': timedelta(hours=25),  # Daily scrapers should run ~24h
            'gmaps_extraction': timedelta(hours=168),   # Weekly
            'osm_state': timedelta(hours=720),          # Monthly
            'lead_enrichment': timedelta(hours=25),     # Daily
        }
    
    async def check_all(self) -> HealthReport:
        """Returns stale + failed scrapers"""
        report = HealthReport()
        
        for scraper_name, threshold in self.thresholds.items():
            last_run = await self.db.get_last_successful_run(scraper_name)
            age = datetime.utcnow() - last_run.completed_at if last_run else None
            
            if age and age > threshold:
                report.add_stale(scraper_name, age, threshold)
            
            # Check DLQ backlog
            dlq_count = await self.db.count_dlq_records(scraper_name)
            if dlq_count > ALERT_THRESHOLD:
                report.add_dlq_alert(scraper_name, dlq_count)
        
        return report

# packages/api/routers/health_router.py (NEW FILE)
@router.get("/api/v1/health/scrapers")
async def scraper_health(monitor: ScraperHealthMonitor = Depends()):
    """Real-time health dashboard for ops"""
    report = await monitor.check_all()
    
    if report.has_critical():
        # Trigger AlertAgent signal
        await alert_agent.signal_critical(report)
    
    return report.to_dict()

# packages/temporal/activities/alerting.py (EXTEND)
@activity.defn
async def send_alert(
    channel: str,  # 'slack' | 'sentry' | 'email'
    severity: str, # 'info' | 'warning' | 'critical'
    title: str,
    details: dict,
) -> bool:
    """Route alerts to configured channels"""
    if channel == 'slack':
        await slack_client.post_message(
            channel=config.SLACK_ALERT_CHANNEL,
            text=f"🚨 {title}",
            blocks=[
                {"type": "section", "text": {"type": "mrkdwn", "text": format_details(details)}}
            ]
        )
    elif channel == 'sentry':
        sentry_sdk.capture_message(title, level=severity.lower())
    
    return True
```

**Database Schema Change:**
```sql
-- Migration: 024_scraper_health_tracking.py
ALTER TABLE workflows ADD COLUMN (
    source_name TEXT,                     -- e.g., 'federal_npi', 'gmaps'
    last_record_count INT,                -- How many records processed
    health_status TEXT CHECK (health_status IN ('success', 'partial', 'failed', 'stale')),
    stale_since TIMESTAMP,                -- When did we know it was stale
    alert_sent_at TIMESTAMP
);

CREATE INDEX idx_workflows_source_health ON workflows(source_name, completed_at) WHERE health_status != 'success';
```

**Documentation Updates:**
- Add `docs/operations/health_checks.md` with dashboard URL & thresholds
- Alert escalation matrix: warning → critical → page-on-call

**Success Metric:**
- Ops team gets Slack alert within 5 minutes of scraper exceeding SLA
- Zero silent data gaps longer than documented threshold

**Effort:** 2-3 days | **Impact:** Prevents data rot, ops visibility

---

### 2. **Observability Stack (Logging + Metrics + Traces)** 📊
**Problem:** No centralized observability; debugging production issues requires SSH into containers.

**Current State:**
- Logs written to stdout (picked up by Docker)
- No distributed tracing across API → Temporal → Scrapers
- No metrics (latency, throughput, error rates)

**Improvements Needed:**

```python
# packages/infrastructure/observability/__init__.py (NEW PACKAGE)

# 1. STRUCTURED LOGGING
from pythonjsonlogger import jsonlogger
import logging

def setup_logging(service_name: str, level: str = "INFO"):
    """Structured JSON logging for all services"""
    logger = logging.getLogger()
    handler = logging.StreamHandler()
    formatter = jsonlogger.JsonFormatter(
        '%(timestamp)s %(level)s %(name)s %(message)s %(trace_id)s'
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.setLevel(level)
    return logger

# 2. DISTRIBUTED TRACING
from opentelemetry import trace, metrics
from opentelemetry.exporter.jaeger import JaegerExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

def setup_tracing(service_name: str, jaeger_host: str = "localhost"):
    """Distributed traces across service boundaries"""
    jaeger_exporter = JaegerExporter(
        agent_host_name=jaeger_host,
        agent_port=6831,
    )
    trace.set_tracer_provider(TracerProvider())
    trace.get_tracer_provider().add_span_processor(
        BatchSpanProcessor(jaeger_exporter)
    )
    return trace.get_tracer(service_name)

# 3. PROMETHEUS METRICS
from prometheus_client import Counter, Histogram, Gauge

class ObservabilityMetrics:
    def __init__(self):
        # API metrics
        self.api_requests = Counter(
            'api_requests_total',
            'Total API requests',
            ['method', 'endpoint', 'status_code']
        )
        self.api_latency = Histogram(
            'api_request_duration_seconds',
            'API request latency',
            ['method', 'endpoint'],
            buckets=(0.1, 0.5, 1.0, 2.5, 5.0)
        )
        
        # Workflow metrics
        self.workflow_duration = Histogram(
            'workflow_duration_seconds',
            'Workflow execution time',
            ['workflow_name', 'status'],
            buckets=(10, 60, 300, 1800, 3600)
        )
        self.workflow_active = Gauge(
            'workflows_active',
            'Currently running workflows',
            ['workflow_name']
        )
        
        # Scraper metrics
        self.records_scraped = Counter(
            'records_scraped_total',
            'Total records extracted',
            ['scraper_name', 'status']
        )
        self.scraper_errors = Counter(
            'scraper_errors_total',
            'Scraper errors',
            ['scraper_name', 'error_type']
        )
        self.dlq_records = Gauge(
            'dlq_records_pending',
            'Dead-letter queue backlog',
            ['queue_name']
        )

# Usage in FastAPI
from contextlib import asynccontextmanager
from fastapi import Request

@app.middleware("http")
async def observability_middleware(request: Request, call_next):
    with metrics.api_latency.labels(
        method=request.method,
        endpoint=request.url.path
    ).time():
        response = await call_next(request)
    
    metrics.api_requests.labels(
        method=request.method,
        endpoint=request.url.path,
        status_code=response.status_code
    ).inc()
    
    return response
```

**Configuration:**

```yaml
# config/observability.yaml (NEW FILE)
observability:
  logging:
    level: INFO
    format: json
    output: stdout
  
  tracing:
    enabled: true
    jaeger:
      host: localhost
      port: 6831
      sample_rate: 1.0  # 100% in dev, 10% in prod
  
  metrics:
    enabled: true
    prometheus:
      port: 9090
      path: /metrics
```

**Docker Compose Addition:**

```yaml
# infra/docker-compose.yml additions
jaeger:
  image: jaegertracing/all-in-one:latest
  ports:
    - "16686:16686"  # Jaeger UI
    - "6831:6831/udp"  # Jaeger agent (trace collection)
  environment:
    COLLECTOR_ZIPKIN_HOST_PORT: ":9411"

prometheus:
  image: prom/prometheus:latest
  ports:
    - "9090:9090"
  volumes:
    - ./config/prometheus.yml:/etc/prometheus/prometheus.yml
  command:
    - '--config.file=/etc/prometheus/prometheus.yml'

grafana:
  image: grafana/grafana:latest
  ports:
    - "3002:3000"
  environment:
    GF_SECURITY_ADMIN_PASSWORD: admin
  volumes:
    - ./config/grafana/dashboards:/etc/grafana/provisioning/dashboards
    - ./config/grafana/datasources:/etc/grafana/provisioning/datasources
```

**Documentation Updates:**
- `docs/operations/observability.md` with dashboard URLs
- Grafana dashboards for: API latency, workflow throughput, scraper health, DLQ trends

**Success Metric:**
- Developer can click a trace ID and see: API request → Temporal workflow → activities → scraper
- Ops can find root cause of production issue in < 5 minutes

**Effort:** 3-4 days | **Impact:** Debug production in minutes vs. hours

---

### 3. **Workflow Signal/Query Improvements** 🔄
**Problem:** Cannot easily pause/resume/query running extractions from the portal.

**Current State:**
- Signal support exists but not exposed in API
- No Query endpoints for real-time status
- Portal has to poll `/api/orchestration/{id}/status` every 5 seconds

**Improvements Needed:**

```python
# packages/temporal/workflows/master_orchestrator.py (EXTEND)

@workflow.defn
class MasterOrchestrationWorkflow:
    def __init__(self):
        self.status = WorkflowStatus.STARTING
        self.paused = False
        self.current_phase = None
        self.records_processed = 0
        self.estimated_completion = None
    
    @workflow.signal
    async def pause_workflow(self) -> None:
        """Gracefully pause all running activities"""
        logger.info(f"Pause signal received")
        self.paused = True
        # Existing activities will check self.paused before continuing
    
    @workflow.signal
    async def resume_workflow(self) -> None:
        """Resume from pause"""
        logger.info(f"Resume signal received")
        self.paused = False
    
    @workflow.signal
    async def cancel_workflow(self, reason: str = None) -> None:
        """Cancel and clean up"""
        logger.info(f"Cancel signal: {reason}")
        self.status = WorkflowStatus.CANCELLED
        raise workflow.CancelledError(reason)
    
    @workflow.query
    def get_status(self) -> WorkflowStatusDetail:
        """Live query for dashboard"""
        return WorkflowStatusDetail(
            workflow_id=workflow.info().workflow_id,
            status=self.status.value,
            paused=self.paused,
            current_phase=self.current_phase,
            records_processed=self.records_processed,
            estimated_completion=self.estimated_completion,
            query_time=datetime.utcnow().isoformat()
        )
    
    @workflow.run
    async def execute(self) -> ExtractionResult:
        try:
            self.status = WorkflowStatus.RUNNING
            
            # Phase 1: Federal
            self.current_phase = "federal_ingestion"
            await self._run_phase_with_pause(
                self._federal_ingestion_phase()
            )
            self.records_processed += 10000  # Mock update
            
            # Phase 2: Maps
            self.current_phase = "gmaps_extraction"
            await self._run_phase_with_pause(
                self._gmaps_phase()
            )
            
            self.status = WorkflowStatus.SUCCESS
            return ExtractionResult(status="success", records=self.records_processed)
        
        except Exception as e:
            self.status = WorkflowStatus.FAILED
            self.error = str(e)
            raise
    
    async def _run_phase_with_pause(self, phase_coro):
        """Execute phase while respecting pause signal"""
        while self.paused:
            await workflow.sleep(5)  # Check every 5 sec
        await phase_coro

# packages/api/routers/orchestration.py (EXTEND)

@router.post("/api/v1/orchestration/{workflow_id}/signal/{signal_type}")
async def send_workflow_signal(
    workflow_id: str,
    signal_type: str,  # 'pause' | 'resume' | 'cancel'
    reason: Optional[str] = None,
    temporal_client: TemporalClient = Depends(),
) -> dict:
    """Send signal to running workflow"""
    try:
        if signal_type == "pause":
            await temporal_client.send_signal(
                workflow_id=workflow_id,
                signal_name="pause_workflow"
            )
        elif signal_type == "resume":
            await temporal_client.send_signal(
                workflow_id=workflow_id,
                signal_name="resume_workflow"
            )
        elif signal_type == "cancel":
            await temporal_client.send_signal(
                workflow_id=workflow_id,
                signal_name="cancel_workflow",
                input=reason
            )
        else:
            raise ValueError(f"Unknown signal: {signal_type}")
        
        return {"success": True, "workflow_id": workflow_id, "signal": signal_type}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@router.get("/api/v1/orchestration/{workflow_id}/status")
async def get_workflow_status(
    workflow_id: str,
    temporal_client: TemporalClient = Depends(),
) -> dict:
    """Query live workflow status (no polling needed)"""
    try:
        result = await temporal_client.query(
            workflow_id=workflow_id,
            query_name="get_status"
        )
        return result.payload[0]  # WorkflowStatusDetail
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

@router.get("/api/v1/orchestration")
async def list_workflows(
    status: Optional[str] = None,
    source: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    temporal_client: TemporalClient = Depends(),
) -> list:
    """List running/completed workflows with live status"""
    executions = await temporal_client.list_workflows(
        query=f'ExecutionStatus="{status}"' if status else None,
        limit=limit,
        offset=offset
    )
    
    workflows = []
    for exec in executions:
        status = await temporal_client.query(
            workflow_id=exec.id,
            query_name="get_status"
        )
        workflows.append(status.payload[0])
    
    return workflows
```

**Frontend Update:**

```typescript
// apps/admin-portal/src/app/(dashboard)/orchestration/page.tsx (EXTEND)

export default function OrchestrationPage() {
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  
  // WebSocket for live status (instead of polling)
  useEffect(() => {
    const ws = new WebSocket(`ws://localhost:8000/api/v1/orchestration/live`);
    ws.onmessage = (event) => {
      const update = JSON.parse(event.data);
      setWorkflows(prev => 
        prev.map(w => w.id === update.id ? update : w)
      );
    };
    return () => ws.close();
  }, []);
  
  const handleSignal = async (workflowId: string, signal: string) => {
    const response = await fetch(
      `/api/v1/orchestration/${workflowId}/signal/${signal}`,
      { method: 'POST' }
    );
    if (!response.ok) alert('Signal failed');
  };
  
  return (
    <div className="p-6">
      <div className="grid grid-cols-4 gap-4">
        {workflows.map(w => (
          <div 
            key={w.workflow_id}
            className="border rounded p-4 cursor-pointer"
            onClick={() => setSelectedId(w.workflow_id)}
          >
            <h3 className="font-bold">{w.current_phase}</h3>
            <p className="text-sm">{w.status}</p>
            <p className="text-xs text-gray-500">
              {w.records_processed} records
            </p>
            {w.estimated_completion && (
              <p className="text-xs">
                ~{Math.round(
                  (new Date(w.estimated_completion).getTime() - Date.now()) / 60000
                )} min left
              </p>
            )}
            {selectedId === w.workflow_id && (
              <div className="mt-2 space-y-1 text-xs">
                <button 
                  onClick={() => handleSignal(w.workflow_id, 'pause')}
                  disabled={w.paused}
                  className="bg-yellow-500 text-white px-2 py-1 rounded"
                >
                  Pause
                </button>
                <button 
                  onClick={() => handleSignal(w.workflow_id, 'resume')}
                  disabled={!w.paused}
                  className="bg-green-500 text-white px-2 py-1 rounded"
                >
                  Resume
                </button>
                <button 
                  onClick={() => handleSignal(w.workflow_id, 'cancel')}
                  className="bg-red-500 text-white px-2 py-1 rounded"
                >
                  Cancel
                </button>
              </div>
            )}
          </div>
        ))}
      </div>
    </div>
  );
}
```

**Success Metric:**
- Ops can pause a runaway extraction without restarting worker
- Dashboard updates in real-time (< 1 sec latency) without polling

**Effort:** 2 days | **Impact:** Better operational control, responsive dashboard

---

## Tier 2: Production Readiness (Q1 2027)

### 4. **Durable Authentication & RBAC** 🔐 BLOCKER
**Problem:** Current JWT system is placeholder; no multi-tenancy, no user roles.

**Current State:**
- Tokens stored in memory (stateless but insecure)
- No refresh tokens
- `is_admin` claim is boolean (all-or-nothing)
- No tenant isolation

**Improvements Needed:**

```python
# packages/infrastructure/auth/models.py (REWRITE)

from enum import Enum
from datetime import datetime, timedelta
from pydantic import BaseModel, Field

class Role(str, Enum):
    SUPER_ADMIN = "super_admin"      # Org-level ops
    ORG_ADMIN = "org_admin"          # Tenant admin
    TEAM_LEAD = "team_lead"          # Can manage team exports
    USER = "user"                    # Can search, can't export
    VIEWER = "viewer"                # Read-only

class Permission(str, Enum):
    # Scraper management
    START_EXTRACTION = "start_extraction"
    PAUSE_EXTRACTION = "pause_extraction"
    VIEW_EXTRACTION = "view_extraction"
    
    # Data access
    EXPORT_LEADS = "export_leads"
    VIEW_LEADS = "view_leads"
    VIEW_COMPANIES = "view_companies"
    
    # Admin
    MANAGE_USERS = "manage_users"
    MANAGE_KEYS = "manage_keys"
    VIEW_HEALTH = "view_health"

ROLE_PERMISSIONS = {
    Role.SUPER_ADMIN: set(Permission),  # All
    Role.ORG_ADMIN: {
        Permission.VIEW_EXTRACTION,
        Permission.MANAGE_USERS,
        Permission.EXPORT_LEADS,
        Permission.VIEW_LEADS,
        Permission.VIEW_COMPANIES,
    },
    Role.TEAM_LEAD: {
        Permission.START_EXTRACTION,
        Permission.EXPORT_LEADS,
        Permission.VIEW_LEADS,
        Permission.VIEW_COMPANIES,
    },
    Role.USER: {
        Permission.VIEW_LEADS,
        Permission.VIEW_COMPANIES,
    },
    Role.VIEWER: {
        Permission.VIEW_COMPANIES,
    },
}

class TokenPayload(BaseModel):
    sub: str                           # User ID
    exp: datetime                      # Expiration
    iat: datetime                      # Issued at
    workspace_id: str                  # Tenant ID (required, non-blank)
    email: str
    roles: list[Role]                  # Can have multiple (e.g., ORG_ADMIN + TEAM_LEAD)
    permissions: set[Permission] = Field(default_factory=set)
    
    def has_permission(self, perm: Permission) -> bool:
        return perm in self.permissions

class User(BaseModel):
    id: str
    email: str
    workspace_id: str
    roles: list[Role]
    hashed_password: str
    created_at: datetime
    last_login: datetime = None
    is_active: bool = True

class RefreshToken(BaseModel):
    """Separate refresh token with longer TTL"""
    id: str
    user_id: str
    workspace_id: str
    token: str                         # hashed
    created_at: datetime
    expires_at: datetime
    revoked: bool = False

# packages/infrastructure/auth/service.py (NEW)

from jose import JWTError, jwt
from passlib.context import CryptContext
import secrets
from sqlalchemy.ext.asyncio import AsyncSession

class AuthService:
    def __init__(self, db: AsyncSession, config: Config):
        self.db = db
        self.config = config
        self.pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
        self.algorithm = "HS256"
    
    async def register_user(
        self,
        email: str,
        password: str,
        workspace_id: str,
        roles: list[Role] = [Role.USER],
    ) -> dict:
        """Register new user"""
        # Check if user exists
        existing = await self.db.scalar(
            select(User).where(User.email == email).where(User.workspace_id == workspace_id)
        )
        if existing:
            raise ValueError("User already exists in workspace")
        
        # Create user
        user = User(
            id=str(uuid4()),
            email=email,
            workspace_id=workspace_id,
            roles=roles,
            hashed_password=self.pwd_context.hash(password),
            created_at=datetime.utcnow(),
        )
        self.db.add(user)
        await self.db.commit()
        
        return {"user_id": user.id, "email": user.email, "workspace_id": workspace_id}
    
    async def authenticate_user(self, email: str, password: str, workspace_id: str) -> str:
        """Return access token"""
        user = await self.db.scalar(
            select(User).where(User.email == email).where(User.workspace_id == workspace_id)
        )
        if not user or not self.pwd_context.verify(password, user.hashed_password):
            raise ValueError("Invalid email or password")
        
        # Generate tokens
        access_token = self._generate_access_token(user)
        refresh_token = await self._generate_refresh_token(user)
        
        # Update last_login
        user.last_login = datetime.utcnow()
        await self.db.commit()
        
        return {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "token_type": "bearer",
            "expires_in": 900,  # 15 minutes
        }
    
    def _generate_access_token(self, user: User) -> str:
        """Short-lived access token (15 min)"""
        permissions = ROLE_PERMISSIONS.get(user.roles[0], set())
        
        payload = TokenPayload(
            sub=user.id,
            exp=datetime.utcnow() + timedelta(minutes=15),
            iat=datetime.utcnow(),
            workspace_id=user.workspace_id,
            email=user.email,
            roles=user.roles,
            permissions=permissions,
        )
        
        token = jwt.encode(
            payload.dict(),
            self.config.JWT_SECRET_KEY,
            algorithm=self.algorithm,
        )
        return token
    
    async def _generate_refresh_token(self, user: User) -> str:
        """Long-lived refresh token (7 days)"""
        token_str = secrets.token_urlsafe(32)
        token_hash = self.pwd_context.hash(token_str)
        
        refresh = RefreshToken(
            id=str(uuid4()),
            user_id=user.id,
            workspace_id=user.workspace_id,
            token=token_hash,
            created_at=datetime.utcnow(),
            expires_at=datetime.utcnow() + timedelta(days=7),
        )
        self.db.add(refresh)
        await self.db.commit()
        
        return token_str
    
    async def refresh_access_token(self, refresh_token: str, workspace_id: str) -> str:
        """Use refresh token to get new access token"""
        refresh = await self.db.scalar(
            select(RefreshToken)
            .where(RefreshToken.workspace_id == workspace_id)
            .where(RefreshToken.expires_at > datetime.utcnow())
            .where(~RefreshToken.revoked)
        )
        
        if not refresh or not self.pwd_context.verify(refresh_token, refresh.token):
            raise ValueError("Invalid refresh token")
        
        user = await self.db.get(User, refresh.user_id)
        return self._generate_access_token(user)
    
    async def verify_token(self, token: str) -> TokenPayload:
        """Verify JWT and return payload"""
        try:
            payload = jwt.decode(
                token,
                self.config.JWT_SECRET_KEY,
                algorithms=[self.algorithm]
            )
            return TokenPayload(**payload)
        except JWTError:
            raise ValueError("Invalid token")
    
    async def revoke_refresh_token(self, token_id: str) -> bool:
        """Logout: revoke refresh token"""
        refresh = await self.db.get(RefreshToken, token_id)
        if refresh:
            refresh.revoked = True
            await self.db.commit()
            return True
        return False

# packages/api/dependencies.py (NEW)

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthCredentials

security = HTTPBearer()

async def get_current_user(
    credentials: HTTPAuthCredentials = Depends(security),
    auth_service: AuthService = Depends(),
) -> TokenPayload:
    """Dependency: get authenticated user"""
    try:
        token = credentials.credentials
        payload = await auth_service.verify_token(token)
        return payload
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(e),
            headers={"WWW-Authenticate": "Bearer"},
        )

async def require_permission(
    permission: Permission,
    user: TokenPayload = Depends(get_current_user),
) -> TokenPayload:
    """Dependency: check user has permission"""
    if not user.has_permission(permission):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"User lacks permission: {permission.value}",
        )
    return user

# Example usage in routers
@router.post("/api/v1/orchestration/start")
async def start_extraction(
    request: ExtractionRequest,
    user: TokenPayload = Depends(require_permission(Permission.START_EXTRACTION)),
) -> dict:
    """Only users with START_EXTRACTION permission can call this"""
    # Ensure user can only see their workspace data
    request.workspace_id = user.workspace_id
    # ... rest of logic
```

**Database Migrations:**

```sql
-- Migration: 025_durable_auth_rbac.py
CREATE TABLE users (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL,
    email VARCHAR(255) NOT NULL,
    hashed_password VARCHAR(255) NOT NULL,
    roles TEXT[] NOT NULL,  -- Array of role enums
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_login TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    UNIQUE(workspace_id, email),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id)
);

CREATE TABLE refresh_tokens (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    workspace_id UUID NOT NULL,
    token_hash VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP NOT NULL,
    revoked BOOLEAN DEFAULT FALSE,
    FOREIGN KEY (user_id) REFERENCES users(id),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id)
);

CREATE TABLE workspaces (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    owner_id UUID NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    is_active BOOLEAN DEFAULT TRUE,
    FOREIGN KEY (owner_id) REFERENCES users(id)
);

CREATE INDEX idx_users_workspace_email ON users(workspace_id, email);
CREATE INDEX idx_refresh_tokens_user_workspace ON refresh_tokens(user_id, workspace_id);
CREATE INDEX idx_refresh_tokens_expires ON refresh_tokens(expires_at) WHERE NOT revoked;
```

**Documentation:**
- `docs/security/authentication.md` with flows (register, login, refresh, logout)
- `docs/security/authorization.md` with role matrix
- Migration guide: "Moving from placeholder JWT to durable auth"

**Success Metric:**
- Multi-tenant: Company A cannot see Company B's data, even if they guess workspace_id
- Token refresh works without re-logging in
- Logout revokes all sessions

**Effort:** 5-6 days | **Impact:** Production-critical blocker cleared

---

### 5. **Operational Runbooks & On-Call Playbooks** 📋
**Problem:** Ops team has no documented escalation paths for common failures.

**Current State:**
- `docs/operations/runbook.md` exists but incomplete
- No playbooks for DLQ backlog, scraper stalls, DB connection pool exhaustion
- AlertAgent exists but no runbook for responding to its alerts

**Improvements Needed:**

Create `docs/operations/` with:

```markdown
# docs/operations/playbooks/dlq_backlog_rising.md

## Alert Trigger
- DLQ backlog exceeds 1000 records for > 15 minutes
- Slack alert: "⚠️ DLQ Backlog Critical: {count} pending records"

## Diagnosis
1. Check which scraper/workflow produced the errors:
   ```sql
   SELECT source_name, COUNT(*) as error_count, MAX(created_at)
   FROM dlq_records
   WHERE created_at > NOW() - INTERVAL '1 hour'
   GROUP BY source_name
   ORDER BY error_count DESC;
   ```

2. Check error details:
   ```sql
   SELECT source_name, error_type, error_message, COUNT(*)
   FROM dlq_records
   WHERE source_name = 'federal_npi'
   GROUP BY error_type;
   ```

3. Check if workflow is still running:
   ```
   curl -X GET http://localhost:8233/api/namespaces/default/workflows/federal-ingestion-123
   ```

## Resolution Paths

### Path A: Transient Network Error
**Symptoms:** "Connection timeout", "502 Bad Gateway"
**Action:**
1. Check source availability: `curl https://cerner.ehr.cms.gov/health`
2. Wait 5 minutes (cooldown)
3. Trigger DLQReplayWorkflow: `POST /api/v1/orchestration/dlq-replay`
4. Monitor: `curl http://localhost:8233/workflows/dlq-replay-{id}` for 5 min
5. If replays succeed, alert is resolved
6. If replays fail again, escalate to SRE (see Path D)

### Path B: Source Schema Changed
**Symptoms:** "KeyError: 'npi_number'", "Invalid JSON"
**Action:**
1. Check scraper's schema expectations: `cat packages/scrapers/federal/schemas/npi_schema.py`
2. Check actual source output: SSH into worker container, run:
   ```bash
   python -c "from packages.scrapers.federal.fetch_cms_npi import fetch_npi; import asyncio; print(asyncio.run(fetch_npi(limit=1)))"
   ```
3. If schema mismatch confirmed:
   - Create GitHub issue: "Federal NPI schema change required"
   - Notify eng team (don't attempt fix in playbook)
   - On-call SRE escalates to developer
4. Temporary workaround (if urgent):
   - Pause NPI scraper: `POST /api/v1/orchestration/federal-ingestion/signal/pause`
   - Run other phases first

### Path C: Database Connection Pool Exhausted
**Symptoms:** "psycopg2.OperationalError: too many connections"
**Action:**
1. Check pool status:
   ```sql
   SELECT usename, count(*) FROM pg_stat_activity GROUP BY usename;
   ```
2. If API pods have > 10 connections idle > 5 min:
   - Restart API pods: `kubectl rollout restart deployment/api`
3. Check if long-running query is blocking:
   ```sql
   SELECT pid, query, query_start, state FROM pg_stat_activity WHERE state != 'idle' ORDER BY query_start LIMIT 5;
   ```
4. If query running > 30 min without heartbeat:
   - Kill query: `SELECT pg_terminate_backend(pid);`
   - Check logs: why did query take so long?

### Path D: Escalate to SRE
**When to escalate:**
- DLQ backlog still > 1000 after 1 hour of troubleshooting
- Multiple sources failing simultaneously
- Underlying infrastructure issue (DB replication lag, network partition)

**Escalation:**
1. Create incident: `POST /api/v1/incidents/create`
   ```json
   {
     "title": "DLQ Backlog Critical: Federal + Maps both failing",
     "severity": "P1",
     "description": "See: docs/operations/playbooks/dlq_backlog_rising.md, diagnosis step 1",
     "runbook": "docs/operations/playbooks/dlq_backlog_rising.md"
   }
   ```
2. Page on-call SRE: `POST /api/v1/incidents/{id}/escalate`
3. Continue monitoring, don't attempt emergency restarts without SRE approval

---

# docs/operations/playbooks/scraper_stale_48h.md

## Alert Trigger
- Federal NPI scraper hasn't completed successfully in 48 hours
- Slack alert: "🚨 Federal NPI stale: last success 48h ago"

## Diagnosis
1. Check last workflow execution:
   ```sql
   SELECT workflow_id, status, completed_at, error_message
   FROM workflows
   WHERE source_name = 'federal_npi'
   ORDER BY started_at DESC
   LIMIT 5;
   ```

2. If status = 'RUNNING':
   - Workflow is stuck. Check for heartbeats:
   ```
   curl http://localhost:8233/api/namespaces/default/workflows/{workflow_id}
   ```
   - If no heartbeat in 15 min → activity is hung
   - Escalate to SRE (possible process crash)

3. If status = 'FAILED', check error:
   - See DLQ playbook above

4. If last run was > 48h ago:
   - Check if scheduled job is running:
   ```bash
   kubectl logs -l job-name=federal-ingestion-scheduled --tail=50
   ```
   - If job pod is missing → scheduler issue
   - If job pod exists but never triggered workflow → scheduler misconfigured

## Resolution

### Case 1: Workflow Stuck (RUNNING > 2 hours)
```bash
# 1. Cancel the stuck workflow
curl -X POST http://localhost:8000/api/v1/orchestration/{workflow_id}/signal/cancel \
  -H "Authorization: Bearer $TOKEN"

# 2. Wait 30 seconds for graceful shutdown
sleep 30

# 3. Check if cancellation succeeded
curl http://localhost:8233/api/namespaces/default/workflows/{workflow_id}

# 4. If still running, escalate to SRE (may need worker restart)

# 5. Manually trigger new run
curl -X POST http://localhost:8000/api/v1/orchestration/start \
  -H "Content-Type: application/json" \
  -d '{"workflow_type": "federal_ingestion", "force": true}'

# 6. Monitor new run
curl http://localhost:8000/api/v1/orchestration/{new_workflow_id}/status
```

### Case 2: Scheduler Not Running
```bash
# Check scheduler pod status
kubectl get pods -l component=scheduler

# If pod is CrashLoopBackOff or missing
kubectl logs -l component=scheduler --tail=100

# If configuration issue, update and redeploy
kubectl rollout restart deployment/scheduler

# Manually trigger extraction to verify system works
curl -X POST http://localhost:8000/api/v1/orchestration/start \
  -H "Content-Type: application/json" \
  -d '{"workflow_type": "federal_ingestion"}'
```

---

# docs/operations/playbooks/opensearch_sync_lag_exceeds_threshold.md

## Alert Trigger
- PostgreSQL → OpenSearch replication lag > 1 hour
- Slack alert: "⚠️ Search index lag: {lag_minutes} minutes (threshold: 60)"

## Diagnosis
1. Check CDC queue depth:
   ```sql
   SELECT COUNT(*) as pending_syncs
   FROM outbox_events
   WHERE synced_at IS NULL
     AND created_at < NOW() - INTERVAL '5 minutes';
   ```

2. Check OpenSearch cluster health:
   ```bash
   curl http://opensearch:9200/_cluster/health | jq .
   ```

3. Check sync service logs:
   ```bash
   kubectl logs -l component=opensearch-cdc-sync --tail=100
   ```

## Resolution
1. If OpenSearch is unhealthy (red status):
   - **Do NOT manually intervene**
   - Escalate to SRE: `POST /api/v1/incidents/escalate`
   
2. If sync service is lagging:
   - Increase batch size:
     ```bash
     kubectl set env deployment/opensearch-cdc-sync \
       SYNC_BATCH_SIZE=5000 \
       SYNC_FLUSH_INTERVAL=10
     ```
   - Monitor for 5 minutes
   
3. If lag persists:
   - Pause write-heavy operations:
     ```
     POST /api/v1/orchestration/global-pause
     ```
   - Wait for sync to catch up (monitor via CDC queue depth above)
   - Resume operations:
     ```
     POST /api/v1/orchestration/global-resume
     ```

4. If lag returns to normal:
   - Revert batch size changes (if temporary)
   - Document why it occurred (possible load increase?)

---

# docs/operations/MTTR_targets.md

## Mean Time To Recovery (MTTR) Targets

| Alert | Diagnosis | Resolution | Total MTTR Target |
|-------|-----------|------------|-------------------|
| DLQ backlog > 1000 | 5 min | 10-20 min (auto-replay) | 30 min |
| Scraper stale > 48h | 5 min | 10-30 min (restart) | 45 min |
| Search lag > 1h | 5 min | 15-30 min (batch tuning) | 45 min |
| DB pool exhausted | 2 min | 5 min (pod restart) | 10 min |
| API unavailable | 1 min | 5-10 min (failover) | 15 min |

---

# docs/operations/escalation_matrix.md

| Scenario | On-Call | SRE | Architect | Vendor |
|----------|---------|-----|-----------|--------|
| Single scraper failing | Diagnose via playbook | If persists 30 min | If new source issue | If 3rd-party API down |
| Multiple scrapers failing | Page SRE immediately | Diagnose | If arch issue | If > 3 sources down |
| Data quality degradation | Monitor trends | If persists 4h | If policy needed | N/A |
| Search index corruption | Page SRE immediately | Diagnose & rebuild | If upgrade needed | If OpenSearch down |
| Security incident (breach suspected) | Page SRE immediately | Page Architect | Leads incident | Contact vendor if 3p involved |
```

**Success Metric:**
- MTTR for DLQ backlog < 30 minutes
- Ops team can resolve 80% of common issues without escalating to developers

**Effort:** 3 days (documentation + process review) | **Impact:** Faster incident response, reduced on-call burden

---

## Tier 3: Performance & Scaling (Q2 2027)

### 6. **Search Architecture Evaluation** 🔍

**Problem:** OpenSearch CDC sync is eventual-consistent; real-time search may show stale data.

**Current State:**
- OpenSearch updated via CDC with 5-60 min lag
- Works for BI dashboards, risky for transactional search

**Improvements Needed:**

**Option A: Hybrid Search (Recommended)**
```sql
-- PostgreSQL full-text search for latency-critical queries
-- OpenSearch for complex aggregations/analytics

-- Migration: 026_hybrid_search.py
CREATE TABLE companies_search_index (
    id UUID PRIMARY KEY,
    company_id UUID NOT NULL,
    name TEXT NOT NULL,
    legal_name TEXT,
    domain TEXT,
    industry TEXT,
    description TEXT,
    
    -- Full-text search columns
    search_vector tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('english', name), 'A') ||
        setweight(to_tsvector('english', COALESCE(description, '')), 'B')
    ) STORED,
    
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (company_id) REFERENCES companies(id),
    UNIQUE(company_id)
);

CREATE INDEX idx_companies_search_vector ON companies_search_index USING GiN(search_vector);
CREATE INDEX idx_companies_updated_at ON companies_search_index(updated_at);

-- Real-time search query
SELECT 
    c.id, c.name, c.domain, c.industry,
    ts_rank(csi.search_vector, query) as relevance
FROM companies c
JOIN companies_search_index csi ON c.id = csi.company_id
CROSS JOIN plainto_tsquery('english', 'acme technology') as query
WHERE csi.search_vector @@ query
ORDER BY relevance DESC
LIMIT 50;
```

**Option B: PostgreSQL Native Search (ADR-0004)**
- Keep all search in PostgreSQL (simpler, fewer dependencies)
- Use partitioned tables for scale
- OpenSearch becomes optional analytics layer

**Documentation:**
- `docs/adr/0011-hybrid-search-postgres-opensearch.md`
- Benchmark report: query latency by source/approach

**Effort:** 2-3 weeks (design, implementation, testing) | **Impact:** Sub-second search vs. eventual-consistent

---

### 7. **Distributed Rate Limiting & Backpressure** ⚙️

**Problem:** Scrapers can hammer sources; no coordinated rate-limit handling.

**Current State:**
- Per-scraper rate-limiting (rudimentary)
- No cross-scraper request budgeting
- No feedback loop to workflows when rate-limited

**Improvements Needed:**

```python
# packages/infrastructure/rate_limiting/distributed_quota.py (NEW)

from redis import Redis
from typing import Optional
import asyncio

class DistributedRateLimiter:
    """Redis-backed rate limiting across workers"""
    
    def __init__(self, redis: Redis):
        self.redis = redis
        self.key_prefix = "rate_limit:"
    
    async def acquire(
        self,
        source: str,
        requests_per_minute: int = 60,
        timeout_sec: float = 30,
    ) -> bool:
        """Try to acquire a request token for source"""
        key = f"{self.key_prefix}{source}"
        
        # Lua script: atomic increment + expiry
        script = """
        local key = KEYS[1]
        local limit = tonumber(ARGV[1])
        local window = tonumber(ARGV[2])
        
        local current = redis.call('INCR', key)
        if current == 1 then
            redis.call('EXPIRE', key, window)
        end
        
        if current > limit then
            return 0
        else
            return 1
        end
        """
        
        result = self.redis.eval(
            script,
            1,
            key,
            requests_per_minute,
            60,  # 1-minute window
        )
        
        return bool(result)
    
    async def wait_for_quota(
        self,
        source: str,
        requests_per_minute: int = 60,
        timeout_sec: float = 300,
    ) -> bool:
        """Block until quota available (backpressure)"""
        start = asyncio.get_event_loop().time()
        
        while True:
            if await self.acquire(source, requests_per_minute):
                return True
            
            elapsed = asyncio.get_event_loop().time() - start
            if elapsed > timeout_sec:
                return False
            
            await asyncio.sleep(1)  # Retry every second

# packages/infrastructure/rate_limiting/quota_service.py (NEW)

from dataclasses import dataclass

@dataclass
class SourceQuota:
    source: str
    requests_per_minute: int
    daily_budget: Optional[int]  # None = unlimited
    backoff_strategy: str = 'exponential'  # 'linear' | 'exponential' | 'circuit_break'

QUOTA_CONFIG = {
    'federal_npi': SourceQuota(
        source='federal_npi',
        requests_per_minute=100,
        daily_budget=10000,
    ),
    'sec_edgar': SourceQuota(
        source='sec_edgar',
        requests_per_minute=50,
        daily_budget=5000,
    ),
    'gmaps': SourceQuota(
        source='gmaps',
        requests_per_minute=1000,
        daily_budget=None,  # Google Maps rate limit per quota
    ),
}

# Usage in scraper activity
@activity.defn
async def fetch_federal_npi_batch(
    batch_id: str,
    limit: int,
    rate_limiter: DistributedRateLimiter = Depends(),
) -> list[dict]:
    """Activity: fetch NPI records with backpressure"""
    
    source = 'federal_npi'
    quota = QUOTA_CONFIG[source]
    
    results = []
    
    for record in await npi_client.fetch(batch_id, limit):
        # Request quota before fetching
        success = await rate_limiter.wait_for_quota(
            source=source,
            requests_per_minute=quota.requests_per_minute,
            timeout_sec=60,  # Give up after 60 sec
        )
        
        if not success:
            # Backpressure: too many requests queued
            # Signal workflow to slow down
            await workflow.execute_activity(
                log_rate_limit_backpressure,
                args=[source, batch_id, len(results)],
                retry_policy=RetryPolicy(max_attempts=1),
            )
            break  # Return partial results, let workflow retry
        
        try:
            processed = process_npi_record(record)
            results.append(processed)
        except Exception as e:
            logger.error(f"Error processing NPI record: {e}")
            continue
    
    return results

# Workflow respects backpressure
@workflow.defn
class FederalIngestionWorkflow:
    async def run(self):
        all_results = []
        backoff = 1  # seconds
        
        for batch_id in range(0, total_batches, batch_size=100):
            try:
                results = await workflow.execute_activity(
                    fetch_federal_npi_batch,
                    args=[batch_id, batch_size],
                    retry_policy=RetryPolicy(
                        max_attempts=5,
                        backoff_coefficient=2,
                        initial_interval=timedelta(seconds=backoff),
                    ),
                )
                all_results.extend(results)
                backoff = 1  # Reset on success
            
            except ActivityFailureError as e:
                if 'rate_limit_backpressure' in str(e):
                    # Scraper is backpressured; exponential backoff
                    backoff = min(backoff * 2, 60)
                    logger.warning(f"Rate limit backpressure, backing off {backoff}s")
                    await workflow.sleep(timedelta(seconds=backoff))
                else:
                    raise
        
        return all_results
```

**Monitoring:**
- Dashboard: "NPI requests/min", "NPI daily budget used", "Backoff activities active"

**Effort:** 1-2 weeks | **Impact:** Prevents IP bans, source blacklisting; smoother scaling

---

### 8. **Cost Modeling & Resource Tracking** 💰

**Problem:** No visibility into infrastructure costs; scaling decisions are blind.

**Current State:**
- No per-scraper cost accounting
- No extraction cost per lead
- Database, search, storage costs unclear

**Improvements Needed:**

```python
# packages/infrastructure/cost_tracking/models.py (NEW)

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

@dataclass
class CostEvent:
    timestamp: datetime
    service: str          # 'postgresql', 'opensearch', 's3', 'temporal', 'compute'
    scraper_name: str     # 'federal_npi', 'gmaps', etc.
    workflow_id: str
    resource_type: str    # 'db_queries', 'storage_gb', 'cpu_minutes', 'api_calls'
    quantity: Decimal
    unit_cost: Decimal
    total_cost: Decimal

class CostAnalyzer:
    def __init__(self, db: AsyncSession):
        self.db = db
    
    async def record_extraction_cost(
        self,
        workflow_id: str,
        scraper_name: str,
        records_extracted: int,
        db_queries: int,
        api_calls: int,
        storage_gb: float,
        cpu_minutes: float,
    ) -> CostEvent:
        """Calculate & store total cost for extraction"""
        
        # Unit costs (configurable)
        UNIT_COSTS = {
            'postgresql': Decimal('0.0001'),      # $0.0001 per query
            'api_call': Decimal('0.001'),          # $0.001 per call
            'storage': Decimal('0.023'),           # $0.023 per GB-month (S3 standard)
            'compute': Decimal('0.015'),           # $0.015 per CPU-minute (Kubernetes)
        }
        
        total = (
            Decimal(db_queries) * UNIT_COSTS['postgresql'] +
            Decimal(api_calls) * UNIT_COSTS['api_call'] +
            Decimal(storage_gb) * UNIT_COSTS['storage'] +
            Decimal(cpu_minutes) * UNIT_COSTS['compute']
        )
        
        cost_event = CostEvent(
            timestamp=datetime.utcnow(),
            service='extraction',
            scraper_name=scraper_name,
            workflow_id=workflow_id,
            resource_type='total',
            quantity=Decimal(records_extracted),
            unit_cost=total / Decimal(records_extracted) if records_extracted > 0 else Decimal(0),
            total_cost=total,
        )
        
        self.db.add(cost_event)
        await self.db.commit()
        
        return cost_event
    
    async def cost_per_lead(self, days: int = 30) -> dict:
        """Average cost to extract one lead"""
        query = """
        SELECT 
            scraper_name,
            SUM(total_cost) as total_cost,
            SUM(CAST(quantity as DECIMAL)) as total_records,
            SUM(total_cost) / SUM(CAST(quantity as DECIMAL)) as cost_per_record
        FROM cost_events
        WHERE timestamp > NOW() - INTERVAL '{days} days'
        GROUP BY scraper_name
        ORDER BY total_cost DESC;
        """
        
        result = await self.db.execute(query.format(days=days))
        return {
            row['scraper_name']: {
                'total_cost': float(row['total_cost']),
                'total_records': int(row['total_records']),
                'cost_per_record': float(row['cost_per_record']),
            }
            for row in result.fetchall()
        }

# packages/api/routers/analytics.py (NEW ENDPOINT)

@router.get("/api/v1/analytics/cost-per-extraction")
async def get_cost_analysis(
    days: int = 30,
    cost_analyzer: CostAnalyzer = Depends(),
) -> dict:
    """Cost breakdown by scraper"""
    return await cost_analyzer.cost_per_lead(days=days)

# Dashboard: Show cost trends, alert on cost spikes
```

**Documentation:**
- `docs/operations/cost_model.md` with breakdown
- Pricing recommendation: "Cost $X to extract; charge $Y" → $Z margin

**Effort:** 1-2 weeks | **Impact:** Pricing clarity, profitability tracking

---

## Tier 4: Longer-Term Strategic Improvements (Q3 2027+)

### 9. **Multi-Source Deduplication at Scale** 🔗

**Problem:** Splink-based deduplication is powerful but computationally expensive; scaling to 100M+ records unclear.

**Current State:**
- Splink used for record linkage (federate + gmaps + marketplace data)
- Performance on < 10M records OK; unknown beyond

**Improvements Needed:**
- Benchmark Splink at 50M, 100M, 500M records
- Consider alternatives: Apache Spark, DuckDB, Graph databases
- Document scaling strategy (partitioning, clustering)

**Effort:** 3-4 weeks (R&D + benchmarking) | **Impact:** Enables data products at scale

---

### 10. **Shared API Contracts & Code Generation** 📝

**Problem:** Customer portal + Admin portal both maintain independent API client stubs.

**Current State:**
- `apps/customer-portal/src/lib/api.ts` (manual)
- `apps/admin-portal/src/lib/api.ts` (manual)
- Drift risk: API changes don't auto-propagate to frontends

**Improvements Needed:**
- Generate TypeScript clients from FastAPI OpenAPI spec
- Shared types across portals
- Target: Single-source-of-truth (SSOT) for API contracts

**Effort:** 2-3 weeks | **Impact:** Fewer bugs, faster API evolution

---

### 11. **Mexico Data Source Regulatory Compliance** ⚖️

**Problem:** Mexico data sourcing has regulatory nuances (GDPR, LGPD, local data protection).

**Current State:**
- Multiple Mexico scrapers active
- No documented legal review

**Improvements Needed:**
- Audit: Which Mexico sources are compliant with EU/GDPR?
- Documentation: Data residency, PII handling, deletion rights
- Compliance matrix: "SIEM compliant with GDPR? Yes/No/Ask legal"

**Effort:** 2-3 weeks (legal review) | **Impact:** Risk mitigation, enterprise sales enabler

---

## Summary: Improvement Priorities by Timeline

### **Immediate (This Sprint)**
1. ✅ Health Checks & Alerts (3 days)
2. ✅ Observability Stack (3-4 days)
3. ✅ Workflow Signals/Queries (2 days)
4. 🟡 Test Coverage Audit (1 day)

### **Q1 2027**
5. 🔴 Durable Auth & RBAC (5-6 days) **BLOCKER**
6. 📋 Operational Runbooks (3 days) **CRITICAL**
7. 🔍 Search Architecture (2-3 weeks) **OPTIONAL BUT RECOMMENDED**

### **Q2 2027**
8. ⚙️ Rate Limiting & Backpressure (1-2 weeks)
9. 💰 Cost Modeling (1-2 weeks)

### **Q3 2027+**
10. 🔗 Deduplication Scaling (3-4 weeks)
11. 📝 Shared API Contracts (2-3 weeks)
12. ⚖️ Regulatory Compliance (2-3 weeks)

---

## Success Metrics (OKRs)

| OKR | Target | Current |
|-----|--------|---------|
| **Production Readiness** | Durable auth ✓ + RBAC ✓ + runbooks ✓ | ⚠️ 1/3 |
| **Observability** | MTTR for DLQ backlog < 30 min | ⚠️ Unknown |
| **Data Quality** | Zero silent scraper failures (alerts within 5 min) | ⚠️ Partial |
| **Search Latency** | P50 < 500ms, P99 < 2s | 🟡 Needs measurement |
| **Cost Per Lead** | < $1 extraction cost (varies by source) | 🟡 Needs calculation |
| **Customer Acquisition** | First 3 paying pilots | ❌ 0/3 |

---

**Next Steps:**
1. **Pick Tier 1 items** (health checks, observability) → ship in 2 weeks
2. **Schedule Tier 2 items** (auth, runbooks) → 4-week sprint
3. **Plan product validation** → customer pilots before Q2 scaling work

