# Infrastructure boundaries

## AWS foundation

Terraform defaults to zero resources. Run these local checks from infrastructure/terraform. They use a mock AWS provider for the three policy tests. They require access to the Terraform registry during initialization.

```bash
terraform init -backend=false
terraform fmt -check
terraform validate
terraform test
```

The optional benchmark foundation provisions a versioned private S3 bucket, immutable ECR repository and account-wide monthly budget notification. The operator must provide enabled, account_id, region, monthly_usd and alert_email. The example account used by tests is fictional. No compute or database is deployed. Use a dedicated sandbox account. Treat state and saved plans as sensitive. A new checkout needs an approved remote state backend before collaborative use.

With deployment disabled the resource cost is zero. Before enabling, price the regional S3 current and noncurrent GB-months, PUT and GET requests, ECR image storage, scanning, budget monitoring and egress separately. The budget notification fires at 80% of actual account spend and cannot cap charges. Scratch objects expire after seven days, with another seven days for noncurrent versions. Other prefixes and images persist. No paid deployment was tested or priced.

Before any deployment obtain approval for the account, region, time window, estimated amount and teardown plan. Save and inspect a Terraform plan first. Changing enabled back to false in a live state can propose destruction. Review a separate destroy plan and retain required data before authorized cleanup. Nonempty repositories and buckets are deliberately protected against forced removal. Verify the state inventory and AWS resource inventory after teardown. Review delayed billing separately.

## Kubernetes API

```bash
docker build -f infrastructure/Dockerfile -t atlas-api:local .
kubeconform -strict -summary -kubernetes-version 1.32.0 infrastructure/kubernetes
```

The API is stateless. The manifest requires an existing read-only volume claim named atlas-published and a Secret named atlas-token with key token in namespace atlas. Supply the image to each node or use an approved registry digest. The volume should contain only approved copies of yellow/month/manifest.json, the selected lake snapshots, approved metadata and stream incident reports. Preserve paths relative to artifacts and make the files readable by UID 65532. Never expose local.env, keys, virtual environments, Airflow state or unreviewed raw data. Only same-namespace pods labelled atlas-client=authorized can reach this Service when the CNI enforces network policies.

Check readiness before rolling out. Inspect rollout status and the ReplicaSet history. A failed rollout should be reverted to the previous image revision. These manifests were schema validated. Live scheduling, upgrades, scaling, disruptions and volume recovery need a cluster.
