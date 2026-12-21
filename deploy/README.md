# Deploying NovaSupport

NovaSupport runs in three ways:

| Where | How | Use it for |
|---|---|---|
| Docker Compose | `make up` | Day-to-day development |
| Local Kubernetes (kind) | `make k8s-local-up` | Testing the Kubernetes setup on your laptop; CI runs the same thing |
| Azure Kubernetes Service | Terraform + the **Deploy to AKS** workflow | A real cloud deployment |

```
deploy/
├── k8s/
│   ├── base/              app services: api, ticket-worker (+HPA), mcp-server, init job
│   ├── infra/             in-cluster PostgreSQL, Redis, Redpanda (Kafka), Qdrant
│   └── overlays/
│       ├── local/         kind: 1 replica each, demo secret, local image
│       └── aks/           AKS: ACR image, LoadBalancer for the API, secret from GitHub
└── terraform/azure/       resource group, ACR, AKS, Log Analytics, GitHub OIDC identity
```

## How the Kubernetes setup works

- **One image, many roles.** Every app Deployment uses the same image with a different command, just like `docker-compose.yml`.
- **Startup order.** Each pod has an init container that waits until its dependencies (Kafka, PostgreSQL, Redis, Qdrant, MCP) accept connections. This replaces compose's `depends_on`.
- **One-shot setup.** The `novasupport-init` Job applies the database schema, creates the Kafka topics and seeds demo data. Jobs are immutable, so it is deleted and recreated on every deploy.
- **Health checks.** The API has a liveness probe (`/health`) and a readiness probe (`/health/ready`, which checks the database). The MCP server uses TCP probes.
- **Scaling.** Ticket workers scale from 2 to 4 pods on CPU with a HorizontalPodAutoscaler; 4 pods × 3 consumers matches the 12 partitions of `ticket.created`. Consumer lag (KEDA) would be the better signal and is planned. Any pod can resume any ticket from its PostgreSQL checkpoint. The API keeps at least one pod during node drains (PodDisruptionBudget) and rolls out with zero unavailable pods.
- **Security.** Containers run as a non-root user with all Linux capabilities dropped and privilege escalation disabled. Secrets are never stored in the repository.
- **Monitoring.** API pods carry Prometheus scrape annotations for `/metrics`; on AKS, Container Insights sends node and pod metrics and logs to Log Analytics.

## Local Kubernetes (kind)

Needs Docker, [kind](https://kind.sigs.k8s.io/) and kubectl.

```bash
make k8s-local-up                                   # build, load, deploy, wait
kubectl -n novasupport get pods
kubectl -n novasupport port-forward svc/api 8000:80  # then open http://localhost:8000
make k8s-local-down                                 # delete the cluster
```

Without `ANTHROPIC_API_KEY` the agents use their rule-based fallbacks, so the platform works with no API key.

## Azure (AKS)

**Cost warning:** AKS nodes are billed while they run (roughly a few euros per day for one `Standard_B2ms` node). Run `terraform destroy` when you are done.

### 1. Create the infrastructure

```bash
cd deploy/terraform/azure
cp terraform.tfvars.example terraform.tfvars   # set subscription_id (and location)
az login
terraform init
terraform plan
terraform apply
terraform output
```

### 2. Connect GitHub to Azure

In the GitHub repository settings, add:

- **Secrets:** `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` (from `terraform output`), `ANTHROPIC_API_KEY`, `POSTGRES_PASSWORD`
- **Variables:** `ACR_NAME`, `AKS_NAME`, `AKS_RESOURCE_GROUP` (from `terraform output`)
- An environment called `production`

GitHub logs in to Azure with OIDC: it exchanges a short-lived GitHub token for an Azure token, so no Azure password or client secret is stored anywhere. Only runs on `main` are trusted.

### 3. Deploy

Actions → **Deploy to AKS** → Run workflow. It builds the image, pushes it to ACR tagged with the commit SHA, updates the secret, applies the `aks` overlay and waits for the rollout. The last step prints the API's public IP.

### 4. Tear down

```bash
terraform destroy
```

## CI pipeline (`.github/workflows/ci.yml`)

Runs on every push and pull request:

1. **Lint and unit tests:** ruff and pytest with coverage.
2. **Validate infrastructure:** renders both Kustomize overlays and checks them against the Kubernetes 1.31 schemas with kubeconform; runs `terraform fmt -check` and `terraform validate`.
3. **Build and smoke test:** builds the Docker image, fails on fixable critical vulnerabilities (Trivy), deploys the full platform to a temporary kind cluster, and calls `/health`, `/health/ready` and the ticket endpoint.
4. **Publish:** on `main`, pushes the tested image to GitHub Container Registry, tagged with the commit SHA and `latest`.

## Going to production

The in-cluster PostgreSQL, Redis, Redpanda and Qdrant are fine for demos but are single replicas. For production you would replace them with managed services (Azure Database for PostgreSQL, Azure Cache for Redis, a managed Kafka), add an ingress controller with TLS, store secrets in Key Vault through the Secrets Store CSI driver, and keep Terraform state in a remote backend.
