# 🔄 N8N Integration Guide

**Visual workflow automation for PCrawler**

---

## Overview

N8N provides a **visual, no-code interface** for building crawl workflows. Use it for:
- ✅ Quick prototyping
- ✅ Team collaboration (non-technical users)
- ✅ Simple automation
- ✅ Integration with external services (Slack, Google Sheets, etc.)

**For production/heavy workflows:** Use Airflow instead.

---

## Setup

### Access N8N

- **URL:** http://localhost:5678
- **Auth:** Disabled (for development)

### Import Workflows

1. Open N8N UI
2. Click **Workflows** → **Import from File**
3. Select: `n8n/workflows/01-simple-crawl.json`
4. Edit nodes as needed
5. Click **Execute Workflow**

**Available templates:**
- `01-simple-crawl.json` - Basic crawl workflow
- `02-batch-crawl-export.json` - Batch crawl with export

---

## PCrawler API Endpoints

N8N calls PCrawler via HTTP API:

### 1. Health Check

```http
GET http://api:8000/n8n/health
```

**Response:**
```json
{
  "status": "healthy",
  "service": "pcrawler-n8n-api",
  "timestamp": "2025-01-15T10:00:00",
  "details": {...}
}
```

### 2. Start Crawl

```http
POST http://api:8000/n8n/crawl
Content-Type: application/json

{
  "url": "https://example.com",
  "steps": ["fetch", "parse"],
  "config": {
    "strategy": "auto",
    "selectors": {
      "title": "h1",
      "description": "p.desc"
    },
    "extract_emails": true,
    "extract_phones": true
  }
}
```

**Response:**
```json
{
  "execution_id": "exec_abc123",
  "status": "started",
  "url": "https://example.com"
}
```

### 3. Check Status

```http
GET http://api:8000/n8n/status/{execution_id}
```

**Response:**
```json
{
  "execution_id": "exec_abc123",
  "status": "completed",
  "progress": 100
}
```

### 4. Get Results

```http
GET http://api:8000/n8n/results/{execution_id}
```

**Response:**
```json
{
  "execution_id": "exec_abc123",
  "total": 1,
  "items": [
    {
      "url": "https://example.com",
      "data": {
        "title": "Example",
        "description": "...",
        "emails": ["contact@example.com"],
        "phones": ["0901234567"]
      }
    }
  ]
}
```

### 5. Batch Crawl

```http
POST http://api:8000/n8n/crawl/batch
Content-Type: application/json

{
  "urls": [
    "https://example1.com",
    "https://example2.com"
  ],
  "config": {
    "strategy": "auto",
    "selectors": {...}
  }
}
```

---

## Example Workflows

### Workflow 1: Simple Crawl

```
[Manual Trigger]
    ↓
[HTTP Request: POST /n8n/crawl]
    ↓
[Wait 5 seconds]
    ↓
[HTTP Request: GET /n8n/status/{id}]
    ↓
[IF: completed?]
    ├─ Yes → [Get Results]
    └─ No  → [Loop back to Wait]
```

### Workflow 2: Batch Crawl + Export

```
[Schedule Trigger: Daily 2AM]
    ↓
[Set URLs] (Code node)
    ↓
[HTTP Request: POST /n8n/crawl/batch]
    ↓
[Wait for completion]
    ↓
[Get Results]
    ↓
[Google Sheets: Append rows]
    ↓
[Slack: Send notification]
```

---

## Configuration

### N8N Environment Variables

Already configured in `docker-compose.yml`:

```yaml
environment:
  - N8N_HOST=0.0.0.0
  - N8N_PORT=5678
  - N8N_BASIC_AUTH_ACTIVE=false  # Disabled for dev
  - GENERIC_TIMEZONE=Asia/Ho_Chi_Minh
```

### Enable Authentication (Production)

Edit `docker-compose.yml`:

```yaml
environment:
  - N8N_BASIC_AUTH_ACTIVE=true
  - N8N_BASIC_AUTH_USER=admin
  - N8N_BASIC_AUTH_PASSWORD=your_password
```

Restart:
```bash
docker compose restart n8n
```

---

## Use Cases

### ✅ Use N8N For:

1. **Quick Prototyping**
   - Test selectors visually
   - Iterate quickly
   - No code needed

2. **Team Collaboration**
   - Non-technical team members
   - Marketing, sales teams
   - Visual debugging

3. **Integration Workflows**
   - Crawl → Google Sheets
   - Crawl → Slack notification
   - Crawl → Email alert
   - Crawl → Database → Dashboard

4. **Ad-hoc Tasks**
   - One-time crawls
   - Manual triggers
   - Exploratory testing

### ❌ Use Airflow Instead For:

- Production workloads
- Scheduled batch processing
- Complex Python logic
- Heavy data processing
- Long-running jobs

---

## Building Custom Workflows

### Step 1: Add HTTP Request Node

1. Click **+** → **Action in app** → **HTTP Request**
2. Configure:
   - **Method:** POST
   - **URL:** `http://api:8000/n8n/crawl`
   - **Body:** JSON
   ```json
   {
     "url": "{{ $json.url }}",
     "config": {
       "strategy": "auto",
       "selectors": {
         "title": "h1"
       }
     }
   }
   ```

### Step 2: Extract execution_id

1. Add **Code** node
2. JavaScript:
   ```javascript
   const executionId = $input.item.json.execution_id;
   return { executionId };
   ```

### Step 3: Wait & Poll Status

1. Add **Wait** node (5 seconds)
2. Add **HTTP Request**: `GET http://api:8000/n8n/status/{{$json.executionId}}`
3. Add **IF** node: Check `status === "completed"`
4. Loop back if not completed

### Step 4: Get Results

1. Add **HTTP Request**: `GET http://api:8000/n8n/results/{{$json.executionId}}`
2. Process data as needed

### Step 5: Export/Notify

Add nodes for:
- **Google Sheets** - Append rows
- **Slack** - Send message
- **Email** - Send notification
- **Webhook** - Send to external service

---

## Troubleshooting

### Can't Connect to PCrawler API

**Error:** Connection refused

**Solution:**
```bash
# From N8N container, test:
docker compose exec n8n curl http://api:8000/n8n/health

# Check network:
docker network inspect pcrawler-network
```

Both `n8n` and `api` must be on same network.

### Workflow Execution Timeout

**Cause:** Long-running crawl

**Solution:**
- Increase N8N timeout:
  ```yaml
  environment:
    - EXECUTIONS_TIMEOUT=7200  # 2 hours
  ```
- Or use async pattern (don't wait in workflow)

### Results Empty

**Cause:**
- Selectors wrong
- URL doesn't match expected structure

**Solution:**
- Test selectors in browser first
- Check API logs:
  ```bash
  docker compose logs api | grep error
  ```

---

## Integration Examples

### Google Sheets Export

```
[Get Results]
    ↓
[Function: Transform data]
    ↓
[Google Sheets: Append]
  - Sheet: "Companies"
  - Columns: A=Name, B=Address, C=Phone, D=Email
```

### Slack Notification

```
[Get Results]
    ↓
[Function: Format message]
    ↓
[Slack: Send message]
  - Channel: #crawl-results
  - Message: "Crawled {{ $json.total }} companies"
```

### Email Alert on Errors

```
[Check Status]
    ↓
[IF: has errors?]
    ↓ Yes
[Email]
  - To: admin@company.com
  - Subject: "Crawl failed"
  - Body: "{{ $json.error }}"
```

---

## API vs Airflow

| Feature | N8N + API | Airflow |
|---------|-----------|---------|
| **Interface** | Visual | Code + UI |
| **Learning curve** | Easy | Medium |
| **Power** | Medium | High |
| **Use case** | Simple automation | Production workflows |
| **Code required** | Minimal | Python |
| **Scalability** | Medium | High |
| **Scheduling** | Basic | Advanced |
| **Team** | Everyone | Developers |

---

## Best Practices

### 1. Use Webhooks for Long Crawls

Instead of waiting in workflow:

```
[Start Crawl] → Return immediately
    ↓ (async)
PCrawler finishes → Calls webhook
    ↓
[N8N Webhook Trigger] → Process results
```

### 2. Error Handling

Add error paths in IF nodes:
```
[Check Status]
  ├─ Success → [Get Results]
  └─ Failed  → [Send Alert]
```

### 3. Credentials Management

Store API keys in N8N credentials:
- Settings → Credentials → Add Credential
- Reference in nodes: `{{ $credentials.api_key }}`

### 4. Version Control

Export workflows regularly:
```
Workflow → Menu → Download
```

Save to `n8n/workflows/` folder.

---

**🎉 N8N ready! Import a workflow and start building!**
