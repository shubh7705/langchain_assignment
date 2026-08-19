# ModelRouter AI (Adaptive AI Assistant)
## Complete Codebase Architecture & Request Flow Documentation

> **Target Audience:** Software engineers, AI engineers, and system architects onboarding to or working with the ModelRouter AI codebase.

---

# Table of Contents
1. [Project Overview](#1-project-overview)
2. [Complete Folder & File Structure](#2-complete-folder--file-structure)
3. [File-by-File Documentation](#3-file-by-file-documentation)
4. [Request Lifecycle — Deep End-to-End Traces](#4-request-lifecycle--deep-end-to-end-traces)
5. [Function-Level Request Traces](#5-function-level-request-traces)
6. [AI / LLM Request Flow & Model Routing Engine](#6-ai--llm-request-flow--model-routing-engine)
7. [Database Architecture & Data Flow](#7-database-architecture--data-flow)
8. [Redis, Cache & Memory Flow](#8-redis-cache--memory-flow)
9. [Frontend Architecture & UI Data Flow](#9-frontend-architecture--ui-data-flow)
10. [Backend Architecture & Design Patterns](#10-backend-architecture--design-patterns)
11. [External API Integrations](#11-external-api-integrations)
12. [Authentication & Authorization](#12-authentication--authorization)
13. [Error Handling, Circuit Breaking & Fallbacks](#13-error-handling-circuit-breaking--fallbacks)
14. [Streaming Flow (Server-Sent Events)](#14-streaming-flow-server-sent-events)
15. [System Architecture & Data Flow Diagrams](#15-system-architecture--data-flow-diagrams)
16. [Comprehensive Mermaid Sequence Diagram](#16-comprehensive-mermaid-sequence-diagram)
17. [Configuration & Environment Variables](#17-configuration--environment-variables)
18. [Startup Flow & Lifecycle Management](#18-startup-flow--lifecycle-management)
19. [Module Dependency Map](#19-module-dependency-map)
20. [Important Classes & Functions Master Reference](#20-important-classes--functions-master-reference)
21. [Step-by-Step Request-to-Response Walkthrough](#21-step-by-step-request-to-response-walkthrough)
22. [Performance & Optimization Strategies](#22-performance--optimization-strategies)
23. [Security Analysis: Implemented vs. Potential Improvements](#23-security-analysis-implemented-vs-potential-improvements)
24. [Testing Architecture](#24-testing-architecture)
25. [Deployment Architecture](#25-deployment-architecture)
26. ["If I Modify This File..." Developer Cheat Sheet](#26-if-i-modify-this-file-developer-cheat-sheet)
27. [Identified Architectural Issues & Technical Debt](#27-identified-architectural-issues--technical-debt)
28. [5-Minute Developer Onboarding Summary](#28-5-minute-developer-onboarding-summary)

---

# 1. Project Overview

### Purpose
**ModelRouter AI** is an intelligent, cost-optimizing, multi-model AI Gateway and routing engine. Instead of dispatching every prompt to an expensive frontier model (e.g., GPT-4 / DeepSeek-V3), ModelRouter AI dynamically analyzes user query complexity, required modalities, historical latency, cost ceilings, and error rates to select the optimal model (across Google Gemini, OpenRouter, and Groq providers) in real time.

### Core Problems Solved
1. **Model Cost vs. Quality Trade-off:** Automatically routes simple queries (e.g. conversational greetings, summarization) to fast, inexpensive models while reserving heavyweight reasoning models for complex programming or mathematical challenges.
2. **Transparent Routing Decisions:** Implements a 100-point transparent waterfall algorithm with deep tracing so operators can inspect why any candidate model was dropped, scored, or chosen.
3. **Provider Failover & Circuit Breaking:** Automatically detects provider rate limits or latency spikes and shifts traffic without user interruption.
4. **Decoupled Telemetry:** Emits routing outcomes to Redis Streams for non-blocking asynchronous analytical updates.

### High-Level Architecture Stack
* **Frontend:** Next.js 14 (React 18), TailwindCSS, Framer Motion, Lucide Icons, Recharts, Markdown rendering with SSE streaming.
* **Backend:** FastAPI (Python 3.12, async), Uvicorn, LangChain, Pydantic v2.
* **Database Layer:** PostgreSQL 15 (with asyncpg & SQLAlchemy 2.0 ORM); local SQLite fallback.
* **Cache & Memory Layer:** Redis (RediSearch/Redis-Stack) for conversation session memory, exact-match caching, and Redis Streams for telemetry.
* **Vector / Local Embeddings:** ChromaDB (ephemeral in-memory) + `sentence-transformers` (`all-MiniLM-L6-v2`) for local CPU intent matching; FAISS for RAG document indexing.
* **Observability:** Prometheus FastAPI Instrumentator (`/metrics`), Loguru structured rotating logs, and DB-backed routing logs.

```mermaid
flowchart TD
    subgraph Client ["Client Layer"]
        User(["👤 User / Browser"])
        Frontend["⚛️ Next.js 14 Frontend (:3000)"]
    end

    subgraph Gateway ["API Gateway Layer"]
        FastAPI["⚡ FastAPI Backend (:8000)"]
        AuthMiddleware["🛡️ JWT Auth & OAuth2"]
        Prometheus["📊 Prometheus Metrics (/metrics)"]
    end

    subgraph RoutingEngine ["Transparent Routing Waterfall Engine"]
        IntentAgent["🧠 IntentAgent (Local ChromaDB + MiniLM)"]
        TiktokenCalc["⏱️ Tiktoken Local Token Estimator"]
        CapabilityFilter["🛡️ Stage 1: CapabilityFilter & Circuit Breaker"]
        WeightGen["⚖️ Stage 3: DynamicWeightGenerator (YAML Config)"]
        ScoringService["💯 Stages 4 & 7: 100-Pt Scoring Service"]
        CandidateRanker["🎰 Stage 8: CandidateRanker (Epsilon-Greedy Bandit)"]
    end

    subgraph DataStorage ["Data & Cache Storage"]
        Postgres[(🐘 PostgreSQL 15 / SQLite)]
        Redis[(⚡ Redis Cache & Session Memory)]
        RedisStream["📨 Redis Stream: routing:outcomes"]
        Worker["🔄 Outcome Consumer Background Task"]
    end

    subgraph ExternalLLMs ["External LLM Providers"]
        Google["🌐 Google Gemini API"]
        OpenRouter["🌐 OpenRouter API (DeepSeek/Qwen/Llama)"]
        Groq["🌐 Groq API (Llama-3.3-70B/8B)"]
    end

    User <--> Frontend
    Frontend <-->|REST & SSE Stream| FastAPI
    FastAPI --> AuthMiddleware
    FastAPI --> IntentAgent
    FastAPI --> TiktokenCalc
    FastAPI --> CapabilityFilter
    CapabilityFilter --> WeightGen --> ScoringService --> CandidateRanker
    CandidateRanker --> FastAPI
    
    FastAPI --> Redis
    FastAPI --> Postgres
    FastAPI -->|Stream Tokens| ExternalLLMs
    FastAPI -.->|Emit Telemetry| RedisStream
    RedisStream --> Worker --> Postgres
```

---

# 2. Complete Folder & File Structure

```text
Adaptive AI Assistant/
├── .env                                  # Root environment variables (API keys, JWT, URLs)
├── .env.example                          # Example environment template
├── docker-compose.yml                    # Multi-container orchestration (postgres, redis, backend, frontend)
├── pyproject.toml                        # Backend Python dependencies and package definition
├── uv.lock                               # Locked dependency resolution file
├── README.md                             # Project documentation and quickstart instructions
├── resume_project_description.md         # Summary of system architecture and resume bullet points
├── algorithms/
│   └── reverse_linked_list.py            # Utility algorithm demo script
├── scripts/
│   └── run_backend.ps1                   # Local PowerShell backend launch script
├── backend/
│   ├── Dockerfile                        # Multi-stage Python 3.12 container image definition
│   ├── alembic.ini                       # Alembic migration configuration
│   ├── modelrouter.db                    # Local SQLite database (used in standalone/dev fallback)
│   ├── tests/
│   │   ├── conftest.py                   # Pytest fixtures and async test client setup
│   │   ├── test_api_health.py            # API health check endpoint tests
│   │   └── test_cost_optimizer.py        # Tokenizer and cost optimizer tests
│   └── app/
│       ├── main.py                       # FastAPI application factory, lifespan, seeding, and CORS setup
│       ├── agents/
│       │   ├── evaluation/
│       │   │   └── evaluator.py          # Response evaluation & quality grader agent (LLM-as-judge)
│       │   ├── intent/
│       │   │   └── agent.py              # Semantic anchor search intent classification (ChromaDB + MiniLM)
│       │   └── routing/
│       │       ├── benchmark_service.py  # Model benchmark database accessor with TTL in-memory cache
│       │       ├── candidate_ranker.py   # Top-K candidate selector with Epsilon-Greedy Bandit tie-breaking
│       │       ├── capability_filter.py  # Hard requirement filter, circuit breaker, & tier mismatch checker
│       │       ├── cost_optimizer.py     # Local Tiktoken token counter & tier recommendation engine
│       │       ├── fallback_router.py    # Backup model selector when primary model fails
│       │       ├── history_service.py    # Redis-backed routing history tracker for diversity penalty
│       │       ├── metrics_service.py    # Real-time latency, error-rate, & throughput tracker with TTL cache
│       │       ├── model_selector.py     # Central orchestrator for the 10-stage routing waterfall
│       │       ├── prompt_optimizer.py   # LLM prompt engineer agent for rewriting user prompts
│       │       ├── scoring_service.py    # 100-point multi-attribute scoring calculator
│       │       └── weight_generator.py   # Hot-reloadable YAML-driven routing weight generator
│       ├── analytics/                    # (Reserved for analytics modules)
│       ├── api/
│       │   ├── api_v1.py                 # Main APIRouter combining auth, registry, analytics, chat, routing
│       │   ├── analytics.py              # Dashboard summary, time-series, and provider distribution endpoints
│       │   ├── auth.py                   # User registration, login, and `/me` authentication endpoints
│       │   ├── chat.py                   # SSE streaming chat orchestration endpoint (`/chat/stream`)
│       │   ├── registry.py               # Model registry CRUD & live validation endpoints (`/registry/`)
│       │   └── routing.py                # Dry-run routing trace explainability endpoint (`/route/explain`)
│       ├── cache/
│       │   └── semantic_cache.py         # Redis exact-match & semantic vector cache manager
│       ├── config/
│       │   ├── logger.py                 # Structured, colored Loguru logging configuration
│       │   ├── routing_weights.yaml      # Configurable intent-to-scoring weight lookup table
│       │   └── settings.py               # Pydantic BaseSettings loading `.env` variables
│       ├── database/
│       │   ├── base.py                   # SQLAlchemy DeclarativeBase
│       │   └── session.py                # Async engine & session factory (PostgreSQL / SQLite fallback)
│       ├── events/
│       │   ├── outcome_consumer.py       # Redis Stream background worker updating Postgres metrics asynchronously
│       │   └── outcome_publisher.py      # Non-blocking Redis Stream publisher for routing events
│       ├── memory/
│       │   └── redis_store.py            # Redis list-backed sliding window session conversation store
│       ├── models/
│       │   ├── analytics.py              # RoutingLog, ModelBenchmarks, and ModelMetrics ORM models
│       │   ├── chat.py                   # Conversation and Message ORM models
│       │   └── registry.py               # ModelRegistry ORM model
│       ├── rag/
│       │   ├── document_processor.py     # Multi-format document parser (PDF, TXT, DOCX, CSV, MD) & chunker
│       │   └── retriever.py              # FAISS vector database wrapper for RAG context retrieval
│       ├── schemas/
│       │   ├── analytics.py              # Pydantic schemas for dashboard metrics & distributions
│       │   ├── cost.py                   # Pydantic schema for token estimation & budget constraints
│       │   ├── evaluation.py             # Pydantic schema for response grading output
│       │   ├── intent.py                 # Pydantic schema for intent tasks, tiers, & confidence
│       │   ├── optimization.py           # Pydantic schema for rewritten prompts
│       │   ├── registry.py               # Pydantic schemas for model creation & API responses
│       │   ├── selection.py              # Pydantic schema for winning model selection & routing trace
│       │   └── user.py                   # Pydantic schemas for users, registration, & JWT tokens
│       ├── services/
│       │   ├── auth.py                   # Password hashing (bcrypt) & JWT token encoding/decoding
│       │   ├── model_validator.py        # Live provider validation ping for newly added models
│       │   └── streaming.py              # SSE LangChain token streamer with automatic fallback failover
│       └── tools/
│           ├── __init__.py               # Tool registry aggregator (`get_all_tools()`)
│           ├── calculator.py             # NumExpr-based safe mathematical evaluation tool
│           ├── python_executor.py        # Local Python REPL execution tool
│           └── search.py                 # DuckDuckGo search integration tool
└── frontend/
    ├── Dockerfile                        # Next.js standalone container definition
    ├── package.json                      # Frontend dependencies (Next.js 14, Lucide, Framer Motion, Recharts)
    └── src/
        ├── components/
        │   └── Sidebar.tsx               # Glassmorphic sidebar navigation component
        └── app/
            ├── layout.tsx                # Root layout with dark theme & persistent sidebar
            ├── globals.css               # Tailwind CSS rules & custom glassmorphism styles
            ├── page.tsx                  # System Overview & real-time analytics dashboard
            ├── chat/
            │   └── page.tsx              # Interactive agent workspace with multiline textarea & SSE stop stream
            ├── models/
            │   └── page.tsx              # Model registry management UI with active health validation modal
            ├── analytics/
            │   └── page.tsx              # Deep analytics, token usage area charts, & provider cost breakdown
            └── settings/
                └── page.tsx              # Environment key viewer & database connection status page
```

---

# 3. File-by-File Documentation

| File Path | Purpose | Key Classes / Functions | Primary Dependencies | Invoked By | Calls |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `backend/app/main.py` | App entrypoint, lifespan seeding, Prometheus & CORS setup | `create_app()`, `lifespan()` | `FastAPI`, `SQLAlchemy`, `Prometheus`, `SemanticCacheManager` | Uvicorn server | `api_router`, `start_outcome_consumer()` |
| `backend/app/api/chat.py` | Main chat route handling intent, routing, logging, & SSE | `stream_chat_endpoint()`, `ChatRequest` | `IntentAgent`, `ModelSelectionAgent`, `StreamingService` | Frontend `/chat` | `ModelSelectionAgent`, `StreamingService` |
| `backend/app/api/routing.py` | Dry-run endpoint for inspecting routing decisions | `explain_routing()`, `RoutingExplainRequest` | `ModelSelectionAgent`, `IntentClassification` | Developers / Admin | `ModelSelectionAgent.execute()` |
| `backend/app/api/registry.py` | Model Registry CRUD & real-time provider validation | `get_all_models()`, `add_model()` | `ModelRegistry`, `validate_model_active` | Frontend `/models` | `validate_model_active()`, DB Session |
| `backend/app/api/analytics.py` | Aggregates analytical statistics & distribution data | `get_dashboard_summary()`, `get_routing_distribution()` | `RoutingLog`, `ModelRegistry` | Frontend Dashboard | DB Queries |
| `backend/app/api/auth.py` | User registration, login, and JWT issuance | `register()`, `login()`, `read_users_me()` | `OAuth2PasswordRequestForm`, `auth.py` service | Frontend / Users | `bcrypt`, `create_access_token()` |
| `backend/app/agents/intent/agent.py` | Local semantic anchor intent detection | `IntentAgent.execute()`, `_initialize_chroma()` | `chromadb`, `SentenceTransformer` | `chat.py` | In-memory ChromaDB |
| `backend/app/agents/routing/model_selector.py` | 10-stage routing waterfall orchestrator | `ModelSelectionAgent.execute()` | `CapabilityFilter`, `ScoringService`, `CandidateRanker` | `chat.py`, `routing.py` | All Routing Sub-services |
| `backend/app/agents/routing/capability_filter.py` | Hard constraints, tier mismatch, & circuit breaker | `CapabilityFilter.filter()` | `ModelRegistry`, `ModelMetrics`, `ModelBenchmarks` | `ModelSelectionAgent` | None (Pure Logic) |
| `backend/app/agents/routing/scoring_service.py` | 100-point multi-attribute scoring calculator | `ScoringService.score_model()` | `RoutingWeights`, `ModelBenchmarks`, `ModelMetrics` | `ModelSelectionAgent` | None (Pure Math) |
| `backend/app/agents/routing/candidate_ranker.py` | Top-K candidate sorting & bandit tie-breaking | `CandidateRanker.select_best_model()` | `ModelRegistry`, `settings.BANDIT_EPSILON` | `ModelSelectionAgent` | Random generator |
| `backend/app/agents/routing/weight_generator.py` | Intent-driven dynamic weight generator with TTL | `DynamicWeightGenerator.get_weights()` | `PyYAML`, `routing_weights.yaml` | `ModelSelectionAgent` | Local YAML file |
| `backend/app/agents/routing/cost_optimizer.py` | Local Tiktoken estimation & tier assignment | `CostOptimizationAgent.execute()` | `tiktoken` | `chat.py` / Router | Tiktoken BPE tokenizer |
| `backend/app/agents/routing/benchmark_service.py` | Model benchmark data fetching with in-memory TTL | `BenchmarkService.get_benchmarks()` | `ModelBenchmarks`, `AsyncSession` | `ModelSelectionAgent` | PostgreSQL / SQLite |
| `backend/app/agents/routing/metrics_service.py` | Runtime latency/error metrics fetch & update | `MetricsService.get_metrics()`, `update_metrics_after_request()` | `ModelMetrics`, `AsyncSession` | `ModelSelectionAgent`, `outcome_consumer` | PostgreSQL / SQLite |
| `backend/app/agents/routing/history_service.py` | Recent model selection history for diversity | `RoutingHistoryService.record_selection()`, `get_recent_selections()` | `redis.asyncio` | `ModelSelectionAgent`, `outcome_consumer` | Redis List / Memory Fallback |
| `backend/app/agents/routing/fallback_router.py` | Backup model selector when primary model fails | `FallbackRouter.get_fallback_model()` | `ModelRegistry` | System Failover | None |
| `backend/app/agents/routing/prompt_optimizer.py` | Prompt re-writing and engineering agent | `PromptOptimizationAgent.execute()` | `ChatGoogleGenerativeAI` | Optimization Pipeline | Google Gemini API |
| `backend/app/agents/evaluation/evaluator.py` | LLM-as-a-judge response quality grader | `EvaluationAgent.execute()` | `ChatGoogleGenerativeAI`, `ResponseEvaluation` | Quality Gate | Google Gemini API |
| `backend/app/services/streaming.py` | SSE token stream generator with LangChain & fallback | `StreamingService.stream_chat()` | `ChatGoogleGenerativeAI`, `ChatOpenAI`, `RedisMemoryStore` | `chat.py` | Provider APIs, Redis |
| `backend/app/services/model_validator.py` | Live test prompt to verify new models | `validate_model_active()` | `ChatGoogleGenerativeAI`, `ChatOpenAI` | `registry.py` | Provider APIs |
| `backend/app/services/auth.py` | JWT token management and password hashing | `get_password_hash()`, `verify_password()`, `create_access_token()`, `get_current_user()` | `bcrypt`, `PyJWT` | `auth.py`, `chat.py` | Cryptographic primitives |
| `backend/app/memory/redis_store.py` | Sliding window session conversation memory | `RedisMemoryStore.add_message()`, `get_history()` | `redis.asyncio` | `StreamingService` | Redis Lists |
| `backend/app/events/outcome_publisher.py` | Fire-and-forget Redis Stream telemetry publisher | `publish_outcome_event()` | `redis.asyncio` | `chat.py` | Redis Stream `routing:outcomes` |
| `backend/app/events/outcome_consumer.py` | Background worker consuming stream telemetry | `start_outcome_consumer()`, `_process_event()` | `redis.asyncio`, `MetricsService`, `RoutingHistoryService` | `main.py` lifespan | Redis, PostgreSQL |
| `backend/app/cache/semantic_cache.py` | Redis exact match & semantic cache manager | `SemanticCacheManager.initialize_cache()` | `langchain_community.cache.RedisCache` | `main.py` | Redis |
| `backend/app/rag/document_processor.py` | Multi-format document loader and chunker | `DocumentProcessor.process_and_chunk()` | `langchain_community.document_loaders` | RAG Ingestion | Local Filesystem |
| `backend/app/rag/retriever.py` | FAISS vector store creation and query retrieval | `RAGRetriever.ingest_documents()`, `retrieve_context()` | `FAISS`, `GoogleGenerativeAIEmbeddings` | RAG Pipeline | Local FAISS Index, Google API |
| `backend/app/tools/calculator.py` | Safe mathematical expression calculator tool | `calculator()` | `numexpr` | LangChain Agent Tools | `numexpr.evaluate` |
| `backend/app/tools/python_executor.py` | Local Python REPL code execution tool | `python_executor()` | Python standard `exec`, `io.StringIO` | LangChain Agent Tools | Local Python Runtime |
| `backend/app/tools/search.py` | DuckDuckGo web search tool | `web_search()` | `duckduckgo_search` | LangChain Agent Tools | DuckDuckGo Web API |
| `frontend/src/app/chat/page.tsx` | Interactive chat page with SSE reader & abort button | `ChatInterface()`, `handleSubmit()`, `stopStreaming()` | `React`, `framer-motion`, `ReactMarkdown` | Next.js Router | Backend `/api/v1/chat/stream` |
| `frontend/src/app/models/page.tsx` | Model management page with live validation modal | `ModelsRegistry()`, `handleAddModel()` | `React`, `framer-motion`, `lucide-react` | Next.js Router | Backend `/api/v1/registry/` |
| `frontend/src/app/analytics/page.tsx` | Analytical metrics & cost visualization | `AnalyticsDashboard()` | `recharts`, `framer-motion` | Next.js Router | Backend `/api/v1/analytics/*` |
| `frontend/src/app/page.tsx` | Main dashboard overview | `Dashboard()` | `recharts`, `framer-motion` | Next.js Router | Backend `/api/v1/analytics/*` |

---

# 4. Request Lifecycle — Deep End-to-End Traces

Below are the end-to-end traces for the two most critical paths in the system.

## Trace 1: Chat Query Execution (`POST /api/v1/chat/stream`)
**User Query:** `"Write a Python script to calculate the Fibonacci series using dynamic programming."`

```text
1. [User Interaction]
   User types prompt in frontend textarea at http://localhost:3000/chat and presses [Enter].
   ↓
2. [Frontend Event Handler: frontend/src/app/chat/page.tsx -> handleSubmit()]
   - Prevents default form submit.
   - Appends user message to React state `messages`.
   - Creates a placeholder message with `isStreaming: true`.
   - Initializes `AbortController` and stores in `abortControllerRef`.
   - Dispatches `fetch("http://localhost:8000/api/v1/chat/stream", { method: "POST", signal, body })`.
   ↓
3. [Network Layer]
   HTTP POST sent with JSON: `{"query": "...", "session_id": "ui_session"}`.
   Headers include Bearer JWT token.
   ↓
4. [FastAPI Routing & Auth: backend/app/api/chat.py -> stream_chat_endpoint()]
   - `Depends(get_current_user)` (backend/app/services/auth.py) validates the JWT payload against `JWT_SECRET_KEY`.
   - `Depends(get_db)` (backend/app/database/session.py) provides an isolated `AsyncSession`.
   ↓
5. [Token Estimation: backend/app/api/chat.py]
   - Uses `tiktoken.get_encoding("cl100k_base")` to locally count prompt tokens (~22 tokens) + 200 history overhead = 222 tokens.
   ↓
6. [Intent Classification: backend/app/agents/intent/agent.py -> IntentAgent.execute()]
   - Embeds query using local `SentenceTransformer('all-MiniLM-L6-v2')`.
   - Queries in-memory `ChromaDB` anchor collection.
   - Nearest anchor: `"Write a python script to reverse a string"` (Task: `coding`).
   - Computes L2 confidence score: `0.84`.
   - Maps metadata: `complexity="high"`, `requires_tools=False`, `recommended_tier="powerful"`.
   ↓
7. [Cost & Tier Packaging: backend/app/schemas/cost.py -> CostOptimization]
   - Packages `CostOptimization(estimated_tokens=222, recommended_tier="powerful", max_budget_usd=0.05)`.
   ↓
8. [Routing Waterfall Execution: backend/app/agents/routing/model_selector.py -> ModelSelectionAgent.execute()]
   - Queries `ModelRegistry` for active models.
   - Fetches benchmarks & metrics via `BenchmarkService` and `MetricsService` (hitting in-process TTL cache).
   - Passes candidates to `CapabilityFilter.filter()`:
     * Discards inactive models.
     * Evaluates `circuit_breaker` (error rate > 0.20).
     * Evaluates `tier_mismatch` (since recommended tier is `powerful`, filters out weak models).
     * Generates `trace` dictionary for all dropped models.
   - Generates weights via `DynamicWeightGenerator.get_weights("coding")`:
     * Weights: `coding=0.45, reasoning=0.25, latency=0.15, cost=0.15`.
   - Scores eligible models via `ScoringService.score_model()` on a 100-point scale:
     * Calculates `base_capability` (max 60), `arena_bonus` (max 20), penalties for latency, cost, error, and recent diversity.
   - Ranks models via `CandidateRanker.select_best_model()`:
     * Evaluates top contenders. Epsilon-greedy bandit checks for ties and selects `deepseek/deepseek-chat` (or `gpt-oss-120b`).
     * Populates `trace` with `"selected"` and `"runner_up"` states.
   ↓
9. [Telemetry Recording: backend/app/api/chat.py]
   - Writes `RoutingLog` to PostgreSQL.
   - Appends `[query, intent]` to local `chat_intents.csv`.
   ↓
10. [Streaming Execution: backend/app/services/streaming.py -> StreamingService.stream_chat()]
    - Initializes LangChain provider client (e.g. `ChatOpenAI(base_url="https://openrouter.ai/api/v1")`).
    - Retrieves last 6 messages for `session_id="ui_session"` from Redis via `RedisMemoryStore.get_history()`.
    - Formats messages into `HumanMessage` / `AIMessage` array.
    - Yields initial SSE event with selected model name: `data: {"model": "deepseek/deepseek-chat"}\n\n`.
    - Iterates over `llm.astream(messages)`, yielding each chunk as `data: {"token": "..."}\n\n`.
    - (If provider throws an exception, seamlessly catches and streams from `gemini-2.5-flash` fallback).
    - Saves updated exchange to Redis list `chat_history:ui_session`.
    - Yields final `data: [DONE]\n\n`.
    ↓
11. [Frontend SSE Reader: frontend/src/app/chat/page.tsx]
    - Reads chunks from `response.body.getReader()`.
    - Parses `data: ` SSE frames, appends tokens to React markdown state in real-time.
    - Clears `isStreaming` flag when `[DONE]` is received.
```

---

## Trace 2: Dynamic Model Registration & Live Health Check (`POST /api/v1/registry/`)
**Admin Request:** Adding `meta-llama/llama-3-8b-instruct` via OpenRouter.

```text
1. [User Action]
   Admin opens Model Registry modal in frontend, enters model name, provider, cost, and clicks "Verify & Add".
   ↓
2. [Frontend Submission]
   POST request to `http://localhost:8000/api/v1/registry/` with JSON payload.
   ↓
3. [FastAPI Endpoint: backend/app/api/registry.py -> add_model()]
   - Checks DB for duplicate model name (`select(ModelRegistry).where(...)`).
   ↓
4. [Live Health Ping: backend/app/services/model_validator.py -> validate_model_active()]
   - Instantiates temporary provider client with `max_tokens=5`.
   - Sends test prompt `ainvoke("Respond with 'ok'")`.
   - If provider responds, validation passes; otherwise throws `ValueError("Model returned empty response")` with 400 Bad Request.
   ↓
5. [Database Persistence]
   - Instantiates `ModelRegistry` entity and executes `db.add(new_model)`.
   - Executes `db.flush()` to generate model UUID.
   - Automatically initializes default tracking records:
     * `ModelBenchmarks(model_id=new_model.id)`
     * `ModelMetrics(model_id=new_model.id)`
   - Executes `db.commit()` and returns `ModelRegistryResponse`.
   ↓
6. [Frontend UI Update]
   - Modal closes, registry table refreshes and displays the newly verified active model.
```

---

# 5. Function-Level Request Traces

### `backend/app/api/chat.py -> stream_chat_endpoint(request, current_user, db)`
* **Trigger:** HTTP POST `/api/v1/chat/stream`.
* **Arguments:** `request: ChatRequest`, `current_user: dict`, `db: AsyncSession`.
* **Internal Logic:**
  1. Inspects `request.manual_model_id`. If provided, queries `ModelRegistry` directly; skips auto-routing.
  2. If auto-routing, calls `tiktoken.encode()` on `request.query` to estimate token count.
  3. Calls `await IntentAgent().execute(request.query)` to obtain intent task, complexity, and recommended tier.
  4. Calls `await ModelSelectionAgent().execute(db, intent_data, cost_data)` to execute the 10-stage waterfall.
  5. Inserts a new `RoutingLog` record into the database.
  6. Returns a `StreamingResponse` wrapping `StreamingService.stream_chat()`.
* **External Calls:** ChromaDB, SQLite/Postgres DB, Provider APIs.
* **Return:** `fastapi.responses.StreamingResponse` (`text/event-stream`).

### `backend/app/agents/routing/model_selector.py -> ModelSelectionAgent.execute(db, intent_data, cost_data)`
* **Trigger:** Called by `chat.py` or `routing.py`.
* **Arguments:** `db: AsyncSession`, `intent_data: IntentClassification`, `cost_data: CostOptimization`.
* **Internal Logic:**
  1. Queries all active models: `select(ModelRegistry).where(ModelRegistry.is_active)`.
  2. Pre-fetches benchmarks and metrics via `BenchmarkService(db).get_benchmarks()` and `MetricsService(db).get_metrics()`.
  3. Calls `CapabilityFilter.filter(models, intent_data, budget, metrics, benchmarks, recommended_tier)`.
  4. Calls `DynamicWeightGenerator.get_weights(intent_data.task)`.
  5. Iterates through eligible models, calling `ScoringService.score_model(...)`. Populates `trace[m_id]`.
  6. Calls `CandidateRanker.select_best_model(scored_models, trace, top_k=3)`.
  7. Invokes `RoutingHistoryService().record_selection(selected_model.id, task_type)`.
  8. Constructs and returns `ModelSelection` with the full `trace` dictionary.
* **Return:** `app.schemas.selection.ModelSelection`.

---

# 6. AI / LLM Request Flow & Model Routing Engine

The routing engine replaces opaque heuristics with a **Transparent 10-Stage Routing Waterfall**:

```mermaid
flowchart TD
    Prompt[User Prompt] --> Intent[Stage 1: Intent & Semantic Anchor Match]
    Intent --> CapFilter[Stage 2: CapabilityFilter & Circuit Breaker]
    CapFilter --> Weights[Stage 3: Dynamic Weight Generation]
    Weights --> Scoring[Stages 4 & 7: 100-Point Scoring Engine]
    Scoring --> Ranker[Stage 8: Candidate Ranker & Bandit Tie-Break]
    Ranker --> TraceOut[Stage 10: Routing Trace & Explanations]
```

### Stage 1: Semantic Intent Detection (`IntentAgent`)
* **Technology:** Local in-memory ChromaDB vector collection + `SentenceTransformer('all-MiniLM-L6-v2')`.
* **Mechanism:** Converts user prompt into a 384-dimensional vector and executes an L2 distance nearest-neighbor query against 15 predefined anchor prompts (e.g. coding, math, translation, creative, chat, rag, sql).
* **Output:** `task` name, `confidence` score (`max(0.0, 1.0 - distance)`), `complexity` (`low`/`medium`/`high`), and `recommended_tier` (`fast`/`powerful`).

### Stage 2: Capability & Tier Filtering (`CapabilityFilter`)
* **Elimination Checks:**
  1. **Inactive Filter:** Models with `is_active=False` are dropped (`reason: "inactive_in_registry"`).
  2. **Circuit Breaker:** If `model_metrics.error_rate > CIRCUIT_BREAKER_ERROR_THRESHOLD` (default 0.20), model is dropped (`reason: "circuit_breaker_triggered"`).
  3. **Tier Mismatch:** If `recommended_tier == "fast"` but a model is classified as powerful (cost > $0.05/1k or Arena Score > 1150), it is dropped (`reason: "tier_mismatch"`).
  4. **Strict Modality Checks:** Validates `supports_tools`, `supports_vision`, and `cost <= max_budget_usd`.
* **Graceful Relaxation:** If strict filtering yields 0 models, it progressively relaxes constraints: `dropped_budget` → `dropped_tools` → `dropped_vision` → `fallback_all_active`.

### Stage 3: Dynamic Weight Generation (`DynamicWeightGenerator`)
* Loads weights from `backend/app/config/routing_weights.yaml`.
* In-process monotonic clock TTL cache (`ROUTING_CACHE_TTL_SECONDS=10`) allows editing YAML weights in production without restarting containers.
* Maps intents to dimension weights (e.g. `coding` intent allocates 45% to coding benchmarks, 25% to reasoning, 15% to latency, and 15% to cost).

### Stages 4 & 7: 100-Point Multi-Attribute Scoring (`ScoringService`)
The score is calculated on a standardized 100-point scale:

$$\text{Final Score} = \text{Base Capability (Max 60)} + \text{Arena Bonus (Max 20)} - \sum \text{Penalties (Max 40)}$$

1. **Base Capability (Max 60 pts):**
   $$\text{raw\_capability} = \sum (\text{benchmark\_score}_i \times \text{weight}_i)$$
   $$\text{base\_capability} = \min(\text{raw\_capability} \times 6.0, 60.0)$$
2. **Arena Generalist Bonus (Max 20 pts):**
   $$\text{arena\_normalized} = \max\left(0.0, \min\left(1.0, \frac{\text{arena\_score} - 1000}{300}\right)\right)$$
   Applied with full weight (20 pts) when intent confidence is low (< 0.60) to favor proven generalists.
3. **Penalties (Max 40 pts total):**
   * **Cost Penalty (Max 10):** Normalized against the highest eligible model cost.
   * **Latency Penalty (Max 10):** Calculated from moving average latency (`average_latency_ms`).
   * **Error Penalty (Max 10):** Scaled by `error_rate * 10.0`.
   * **Diversity Penalty (Max 10):** Deducts 2 points per recent selection in the last 10 requests (`recent_count * 2.0`) to avoid overusing a single provider.

### Stage 8: Top-K Ranking & Epsilon-Greedy Bandit (`CandidateRanker`)
* Sorts candidates by score descending.
* Identifies tied candidates within a 5% margin of the highest score.
* **Deterministic Selection:** If only 1 clear winner exists, it is selected immediately.
* **Epsilon-Greedy Exploration:** If multiple models tie:
  * With probability $\epsilon$ (`BANDIT_EPSILON=0.10`), randomly explores an alternative candidate.
  * With probability $1 - \epsilon$, exploits the candidate with the best observed real-world capability vs. error ratio:
    $$\text{exploit\_score} = \text{base\_capability} \times \left(1.0 - \frac{\text{error\_penalty}}{10.0}\right)$$

---

# 7. Database Architecture & Data Flow

### Technology & Connection Management
* **Database:** PostgreSQL 15 (Docker service `modelrouter_postgres`) with fallback to local SQLite (`modelrouter.db`).
* **Driver:** `asyncpg` for PostgreSQL, `aiosqlite` for SQLite.
* **ORM:** SQLAlchemy 2.0 with `DeclarativeBase` and `async_sessionmaker`.
* **Session Lifecycle:** `get_db()` FastAPI dependency yields a scoped `AsyncSession` per request and cleanly closes it upon response completion.

```mermaid
erDiagram
    MODELS ||--o{ ROUTING_LOGS : "routes to"
    MODELS ||--|| MODEL_BENCHMARKS : "has"
    MODELS ||--|| MODEL_METRICS : "tracks"
    CONVERSATIONS ||--o{ MESSAGES : "contains"
    CONVERSATIONS ||--o{ ROUTING_LOGS : "logs"

    MODELS {
        string id PK
        string name UK
        string provider
        float cost_per_1k_tokens
        boolean supports_streaming
        boolean supports_vision
        boolean supports_tools
        boolean is_active
        datetime created_at
    }

    MODEL_BENCHMARKS {
        string id PK
        string model_id FK
        float coding_score
        float reasoning_score
        float math_score
        float vision_score
        float creative_score
        float arena_score
    }

    MODEL_METRICS {
        string id PK
        string model_id FK
        float average_latency_ms
        int requests
        int successful_requests
        int failed_requests
        float error_rate
        float success_rate
        float average_tokens_per_sec
    }

    ROUTING_LOGS {
        string id PK
        string conversation_id FK
        string model_id FK
        string intent_detected
        string complexity_score
        float latency_ms
        int total_tokens
        float estimated_cost
        boolean cache_hit
        boolean is_fallback
        datetime created_at
    }

    CONVERSATIONS {
        string id PK
        string user_id
        string title
        datetime created_at
    }

    MESSAGES {
        string id PK
        string conversation_id FK
        string role
        text content
        int token_count
        datetime created_at
    }
```

---

# 8. Redis, Cache & Memory Flow

Redis (service `modelrouter_redis`, port 6379) serves three core architectural roles:

```mermaid
flowchart LR
    subgraph RedisRoles ["Redis Architectural Responsibilities"]
        direction TB
        subgraph Memory ["1. Session Conversation Memory"]
            Key1["Key: chat_history:{session_id}"]
            Op1["RPUSH + LTRIM (-50, -1) + EXPIRE (86400s)"]
        end
        subgraph Diversity ["2. Routing History Diversity"]
            Key2["Key: routing_history:{task_type}"]
            Op2["LPUSH + LTRIM (0, 9)"]
        end
        subgraph Streams ["3. Telemetry Event Stream"]
            Key3["Stream: routing:outcomes"]
            Op3["XADD (Publisher) -> XREADGROUP (Consumer)"]
        end
    end
```

1. **Sliding-Window Conversation Memory (`RedisMemoryStore`):**
   * Key pattern: `chat_history:{session_id}`
   * Data type: Redis List of JSON strings.
   * Maintains the last 50 messages per session with a 24-hour TTL (`EXPIRE 86400`).
   * When fetching for LLM generation, retrieves the last 6 messages to stay well within token rate limits.
   * **In-Memory Fallback:** If Redis is offline, seamlessly routes to `_fallback_memory` dictionary.

2. **Routing History Tracker (`RoutingHistoryService`):**
   * Key pattern: `routing_history:{task_type}` (e.g. `routing_history:coding`).
   * Stores the last 10 model IDs selected for that task type.
   * Used by `ScoringService` to calculate the diversity penalty.

3. **Decoupled Telemetry Stream (`routing:outcomes`):**
   * Endpoint publishes routing events (`publish_outcome_event`) via `XADD`.
   * `outcome_consumer.py` runs as an asynchronous background worker in the FastAPI event loop, reading via `xreadgroup(groupname="routing_consumer_group")`, updating Postgres `ModelMetrics` without blocking user responses.

---

# 9. Frontend Architecture & UI Data Flow

The frontend is built with **Next.js 14** (App Router) and structured around real-time interactive components:

```mermaid
flowchart TD
    Page["Frontend Page (/chat)"] --> State["React State (messages, input, isTyping)"]
    State --> Submit["handleSubmit()"]
    Submit --> Abort["AbortController.signal"]
    Submit --> Fetch["fetch('/api/v1/chat/stream')"]
    Fetch --> BodyStream["response.body.getReader()"]
    BodyStream --> Decoder["TextDecoder.decode()"]
    Decoder --> Parser["Parse SSE 'data: {...}'"]
    Parser --> UIUpdate["State Dispatch: Append tokens & update active model badge"]
    UIUpdate --> Markdown["<ReactMarkdown> Render with live cursor ▍"]
```

### Key Frontend Pages
* **`/` (Dashboard):** Fetches `/api/v1/analytics/summary` and `/api/v1/analytics/routing-distribution` using `Recharts` for bar and metric visualizations.
* **`/chat` (Agent Workspace):** 
  * Features a dynamic multi-line `<textarea>` supporting `Shift+Enter` for newlines and `Enter` for submission.
  * Real-time streaming token renderer with custom pulsating cursor (`▍`).
  * Live **Stop Generation** button that triggers `abortControllerRef.current.abort()`.
  * Manual model override toggle allowing direct testing of specific models.
* **`/models` (Model Registry):** Interactive table showing live model capabilities (Vision, Tools, Cost). Contains an **Add Model Modal** that pings the backend live validation endpoint before committing new models.
* **`/analytics` (Analytics & Cost):** Displays token usage time-series area charts and cost breakdown grouped by AI provider.
* **`/settings` (Settings):** Security and environment configuration status dashboard.

---

# 10. Backend Architecture & Design Patterns

The backend follows an **Agentic Layered Modular Monolith Architecture**:

```text
[API Layer / Endpoints] (FastAPI Routers: chat.py, registry.py, analytics.py, routing.py)
         │
         ▼
[Agent Orchestration Layer] (ModelSelectionAgent, IntentAgent, EvaluationAgent)
         │
         ▼
[Domain Services Layer] (ScoringService, CapabilityFilter, StreamingService, MetricsService)
         │
         ▼
[Data Access & Infrastructure Layer] (SQLAlchemy ORM, Redis Store, Redis Streams, Vector DB)
```

### Architectural Design Patterns Used
1. **Pipeline / Waterfall Pattern:** `ModelSelectionAgent` organizes model filtering, weighting, scoring, ranking, and explainability into sequential stages.
2. **Strategy Pattern:** `DynamicWeightGenerator` dynamically selects scoring weight strategies based on intent types.
3. **Bandit Exploration Pattern:** `CandidateRanker` uses an Epsilon-Greedy contextual bandit to balance exploiting known top-performing models against exploring tied alternatives.
4. **Outbox / Event-Driven Telemetry:** Decouples heavy analytical metric calculation from the chat response hot-path via Redis Streams (`outcome_publisher.py` → `outcome_consumer.py`).
5. **Circuit Breaker Pattern:** `CapabilityFilter` monitors model error rates and cuts off failing models before they reach the scoring engine.
6. **Graceful Fallback / Failover:** `StreamingService` catches runtime model failures (e.g. rate limits, network timeouts) and dynamically restarts generation on a secondary fallback model (`gemini-2.5-flash`).

---

# 11. External API Integrations

| Provider / API | Purpose | Implementation File | Key Class / Function | Error Handling |
| :--- | :--- | :--- | :--- | :--- |
| **Google Gemini** | Primary generation, prompt optimization, evaluator, fallback | `backend/app/services/streaming.py`, `backend/app/services/model_validator.py` | `ChatGoogleGenerativeAI` | Catches exceptions, emits error SSE event |
| **OpenRouter** | Multi-model provider (DeepSeek, Qwen, Llama, Nemotron, Kimi) | `backend/app/services/streaming.py` | `ChatOpenAI(base_url="https://openrouter.ai/api/v1")` | Automatic fallback to Gemini on failure |
| **Groq** | Ultra-low latency inference (Llama 3.1 8B, Llama 3.3 70B) | `backend/app/services/streaming.py` | `ChatOpenAI(base_url="https://api.groq.com/openai/v1")` | Automatic fallback to Gemini on failure |
| **DuckDuckGo** | Live web search tool for agentic tool use | `backend/app/tools/search.py` | `DDGS().text()` | Returns error string to LLM context |

---

# 12. Authentication & Authorization

```mermaid
sequenceDiagram
    participant User as Client / Frontend
    participant AuthAPI as /api/v1/auth/login
    participant AuthService as backend/app/services/auth.py
    participant ProtectedAPI as /api/v1/chat/stream

    User->>AuthAPI: POST form_data (username, password)
    AuthAPI->>AuthService: verify_password(plain, hashed)
    AuthService-->>AuthAPI: Valid
    AuthAPI->>AuthService: create_access_token(data={"sub": email, "role": role})
    AuthService-->>AuthAPI: Returns JWT access_token
    AuthAPI-->>User: {"access_token": "...", "token_type": "bearer"}

    User->>ProtectedAPI: POST /chat/stream with Header "Authorization: Bearer <JWT>"
    ProtectedAPI->>AuthService: get_current_user(token)
    AuthService->>AuthService: jwt.decode(token, JWT_SECRET_KEY, algorithms=["HS256"])
    AuthService-->>ProtectedAPI: User payload {"email": "...", "role": "..."}
    ProtectedAPI-->>User: Stream Response
```

* **Password Hashing:** Uses `bcrypt` with salt generation (`bcrypt.gensalt()`).
* **JWT Tokens:** Encoded using `PyJWT` with `HS256` algorithm and configurable expiry (`ACCESS_TOKEN_EXPIRE_MINUTES`, default 7 days).
* **Dependency Injection:** Endpoints declare `current_user: dict = Depends(get_current_user)` to validate tokens on protected routes.

---

# 13. Error Handling, Circuit Breaking & Fallbacks

1. **Circuit Breaker Threshold:**
   * Handled in `CapabilityFilter.filter()`.
   * Evaluates `model_metrics.error_rate > 0.20`.
   * Triggered models are instantly dropped with `reason: "circuit_breaker_triggered"`.
2. **Provider Failover in Streaming:**
   * Handled in `StreamingService.stream_chat()`.
   * If primary model generation throws an exception (e.g. 429 Rate Limit), it sends an SSE notification `data: {"fallback": true, "model": "gemini-2.5-flash"}\n\n` and immediately resumes generation from the fallback model.
3. **Graceful Constraint Relaxation:**
   * If user constraints are too strict for any active model (e.g. Budget < $0.0001 with Vision required), `CapabilityFilter` progressively drops constraints (`dropped_budget` → `dropped_tools` → `dropped_vision`) rather than failing the request.

---

# 14. Streaming Flow (Server-Sent Events)

```mermaid
sequenceDiagram
    autonumber
    participant UI as ChatInterface (React)
    participant API as chat.py (/chat/stream)
    participant Streamer as StreamingService
    participant LLM as Provider LLM (e.g. DeepSeek)

    UI->>API: POST /chat/stream
    API->>Streamer: stream_chat(query, session_id)
    Streamer->>LLM: astream(messages)
    Streamer-->>API: yield "data: {"model": "..."}\n\n"
    API-->>UI: Transmit SSE Frame
    loop Token Generation
        LLM-->>Streamer: Chunk ("def ")
        Streamer-->>API: yield "data: {"token": "def "}\n\n"
        API-->>UI: Transmit SSE Frame
        UI->>UI: Append token & re-render Markdown
    end
    Streamer-->>API: yield "data: [DONE]\n\n"
    API-->>UI: Close Stream
```

* **Content-Type:** `text/event-stream; charset=utf-8`.
* **Client Handling:** Consumed via standard `ReadableStreamDefaultReader` with `TextDecoder`.
* **Client-Side Abort:** Clicking the red Stop button triggers `AbortController.abort()`, terminating the HTTP connection immediately.

---

# 15. System Architecture & Data Flow Diagrams

### Complete System Architecture Diagram
```mermaid
graph TB
    subgraph External_Clients ["External Clients"]
        WebBrowser["Web Browser (React / Next.js)"]
        APIClient["API Consumers (cURL / Python SDK)"]
    end

    subgraph Reverse_Proxy ["Edge / Entry"]
        FastAPI_App["FastAPI Application (Port 8000)"]
    end

    subgraph Core_Routing_Engine ["Core AI Gateway & Routing Waterfall"]
        IntentAgent["Intent Detection Agent (MiniLM Embeddings)"]
        CostOpt["Cost Optimizer (Tiktoken Tokenizer)"]
        CapFilter["Stage 1: CapabilityFilter & Circuit Breaker"]
        WeightGen["Stage 3: Dynamic Weight Generator"]
        ScoringSvc["Stages 4 & 7: 100-Point Scoring Service"]
        Ranker["Stage 8: Candidate Ranker (Epsilon-Greedy Bandit)"]
    end

    subgraph Service_Layer ["Services & Memory"]
        StreamSvc["Streaming Service (LangChain)"]
        MemStore["Redis Memory Store (Sliding History)"]
        EventPub["Outcome Publisher (Redis Stream)"]
    end

    subgraph Data_Layer ["Persistence & Async Workers"]
        DB[(PostgreSQL / SQLite)]
        Redis[(Redis Key-Value & Cache)]
        ConsumerWorker["Outcome Consumer Background Worker"]
    end

    subgraph Providers ["AI Providers"]
        GoogleAPI["Google Gemini API"]
        OpenRouterAPI["OpenRouter API"]
        GroqAPI["Groq API"]
    end

    WebBrowser --> FastAPI_App
    APIClient --> FastAPI_App

    FastAPI_App --> IntentAgent
    FastAPI_App --> CostOpt
    FastAPI_App --> CapFilter
    CapFilter --> WeightGen
    WeightGen --> ScoringSvc
    ScoringSvc --> Ranker

    Ranker --> StreamSvc
    StreamSvc --> MemStore
    StreamSvc --> GoogleAPI
    StreamSvc --> OpenRouterAPI
    StreamSvc --> GroqAPI

    FastAPI_App --> DB
    MemStore --> Redis
    FastAPI_App --> EventPub
    EventPub --> Redis
    Redis --> ConsumerWorker
    ConsumerWorker --> DB
```

---

# 16. Comprehensive Mermaid Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    actor User as User
    participant UI as Next.js Chat UI
    participant ChatAPI as backend/app/api/chat.py
    participant Intent as backend/app/agents/intent/agent.py
    participant Router as backend/app/agents/routing/model_selector.py
    participant CapFilter as backend/app/agents/routing/capability_filter.py
    participant Scoring as backend/app/agents/routing/scoring_service.py
    participant Ranker as backend/app/agents/routing/candidate_ranker.py
    participant Streamer as backend/app/services/streaming.py
    participant Redis as Redis Memory
    participant LLM as OpenRouter / Google API
    participant DB as PostgreSQL DB

    User->>UI: Types "Write a fast binary search in Python"
    UI->>ChatAPI: POST /api/v1/chat/stream
    ChatAPI->>Intent: execute(query)
    Intent-->>ChatAPI: IntentClassification(task="coding", tier="powerful")
    ChatAPI->>Router: execute(db, intent_data, cost_data)
    
    Router->>CapFilter: filter(models, intent, budget, metrics, benchmarks)
    CapFilter-->>Router: CandidateResult(models=[deepseek, llama3], trace={...})
    
    Router->>Scoring: score_model() for each eligible model
    Scoring-->>Router: Model scores out of 100 + breakdown metadata
    
    Router->>Ranker: select_best_model(scored_models, trace)
    Ranker-->>Router: Selected Model: "deepseek/deepseek-chat"
    Router-->>ChatAPI: ModelSelection(model="deepseek/deepseek-chat", trace={...})
    
    ChatAPI->>DB: Insert RoutingLog record
    ChatAPI->>Streamer: stream_chat(query, session_id)
    
    Streamer->>Redis: get_history(session_id)
    Redis-->>Streamer: [Previous 6 messages]
    
    Streamer->>LLM: astream(formatted_messages)
    
    loop Stream Tokens
        LLM-->>Streamer: token chunk
        Streamer-->>UI: data: {"token": "..."}\n\n
        UI-->>User: Renders text in real time
    end
    
    Streamer->>Redis: add_message(user_msg), add_message(assistant_msg)
    Streamer-->>UI: data: [DONE]\n\n
```

---

# 17. Configuration & Environment Variables

Variables are managed via `backend/app/config/settings.py` and sourced from the root `.env` file:

```ini
# Application Configuration
APP_NAME=ModelRouter AI
APP_VERSION=1.0.0
DEBUG=false
ENVIRONMENT=development

# Database Configuration
# Local SQLite fallback: sqlite+aiosqlite:///./modelrouter.db
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/modelrouter

# Redis Configuration
REDIS_URL=redis://localhost:6379/0

# JWT Authentication
JWT_SECRET_KEY=********
JWT_ALGORITHM=HS256
ACCESS_TOKEN_EXPIRE_MINUTES=10080

# AI Provider API Keys
GOOGLE_API_KEY=********
OPENROUTER_API_KEY=********
GROQ_API_KEY=********
OPENAI_API_KEY=********
DEEPSEEK_API_KEY=********
QWEN_API_KEY=********

# Routing Engine Tuning
ROUTING_CACHE_TTL_SECONDS=10
CIRCUIT_BREAKER_ERROR_THRESHOLD=0.20
BANDIT_EPSILON=0.10
```

---

# 18. Startup Flow & Lifecycle Management

When the backend starts via `uvicorn app.main:create_app`:

```text
1. Loguru Initialization:
   - setup_logging() configures colorized async console logging & rotating file logs (logs/modelrouter.log).
2. Semantic Cache Init:
   - SemanticCacheManager.initialize_cache() verifies Redis connection and injects cache into LangChain.
3. Lifespan Event Execution (app.main:lifespan):
   - Database Tables Created: Base.metadata.create_all is invoked asynchronously.
   - Default Seed Models: Automatically inserts initial models (gemini-2.5-flash, deepseek-chat, llama-3.1-8b-instant, llama-3.3-70b-versatile, qwen3.6-27b, gpt-oss-120b, gemma-4-31b, nemotron-3, kimi-k2.6) if not already present.
   - Benchmark & Metric Seeding: Initializes baseline ModelBenchmarks and ModelMetrics rows for all models.
   - Background Telemetry Worker: Launches asyncio background task start_outcome_consumer() to continuously read from Redis Stream.
4. Server Ready:
   - Prometheus instrumentator exposes /metrics.
   - App begins accepting requests on port 8000.
```

---

# 19. Module Dependency Map

```text
app.main
 ├── app.config (settings, logger)
 ├── app.cache (semantic_cache)
 ├── app.database (session, base)
 ├── app.models (registry, chat, analytics)
 ├── app.events (outcome_consumer)
 └── app.api.api_v1
      ├── app.api.auth
      │    └── app.services.auth
      ├── app.api.registry
      │    ├── app.models.registry
      │    └── app.services.model_validator
      ├── app.api.analytics
      │    └── app.models.analytics
      ├── app.api.routing
      │    └── app.agents.routing.model_selector
      └── app.api.chat
           ├── app.agents.intent.agent
           ├── app.agents.routing.cost_optimizer
           ├── app.agents.routing.model_selector
           │    ├── capability_filter
           │    ├── weight_generator
           │    ├── scoring_service
           │    ├── candidate_ranker
           │    ├── benchmark_service
           │    ├── metrics_service
           │    └── history_service
           └── app.services.streaming
                └── app.memory.redis_store
```

---

# 20. Important Classes & Functions Master Reference

| Component | File Path | Class / Function | Purpose |
| :--- | :--- | :--- | :--- |
| **ModelSelectionAgent** | `backend/app/agents/routing/model_selector.py` | `class ModelSelectionAgent` | Central orchestrator executing the 10-stage routing waterfall. |
| **CapabilityFilter** | `backend/app/agents/routing/capability_filter.py` | `class CapabilityFilter` | Filters active models based on capabilities, budgets, circuit breaker, and tier matching. |
| **ScoringService** | `backend/app/agents/routing/scoring_service.py` | `class ScoringService` | Computes the 100-point multi-attribute capability score and breakdown metadata. |
| **CandidateRanker** | `backend/app/agents/routing/candidate_ranker.py` | `class CandidateRanker` | Implements Epsilon-Greedy contextual bandit to rank models and break ties. |
| **DynamicWeightGenerator** | `backend/app/agents/routing/weight_generator.py` | `class DynamicWeightGenerator` | Loads and caches intent-specific dimension weights from `routing_weights.yaml`. |
| **IntentAgent** | `backend/app/agents/intent/agent.py` | `class IntentAgent` | Executes local ChromaDB vector anchor search to classify query intent. |
| **StreamingService** | `backend/app/services/streaming.py` | `class StreamingService` | Manages LLM streaming, conversation memory assembly, and provider fallback failover. |
| **RedisMemoryStore** | `backend/app/memory/redis_store.py` | `class RedisMemoryStore` | Maintains a 50-message sliding window conversation history in Redis lists. |
| **ModelValidator** | `backend/app/services/model_validator.py` | `validate_model_active()` | Sends test prompts to provider APIs to verify newly registered models are active. |
| **AuthService** | `backend/app/services/auth.py` | `create_access_token()`, `get_current_user()` | Encodes, decodes, and validates JWT bearer tokens for API protection. |

---

# 21. Step-by-Step Request-to-Response Walkthrough

### Step 1 — User Input
* **Interface:** Frontend chat page (`http://localhost:3000/chat`).
* **Input:** `"What is the capital of France?"`

### Step 2 — Frontend Dispatch
* **File:** `frontend/src/app/chat/page.tsx`
* **Action:** `handleSubmit()` triggers `fetch("http://localhost:8000/api/v1/chat/stream")` with payload `{"query": "What is the capital of France?", "session_id": "ui_session"}`.

### Step 3 — Backend Intent Detection
* **File:** `backend/app/agents/intent/agent.py`
* **Action:** `IntentAgent.execute()` matches `"What is the capital of France?"` with anchor `"What is the capital of France?"` (Task: `question_answering`).
* **Result:** `complexity="low"`, `recommended_tier="fast"`, `confidence=1.0`.

### Step 4 — Routing Waterfall Evaluation
* **File:** `backend/app/agents/routing/model_selector.py`
* **Action:**
  1. `CapabilityFilter` discards expensive models (`deepseek-chat`, `gpt-oss-120b`) due to `tier_mismatch` (since recommended tier is `fast`).
  2. Eligible models (`gemini-2.5-flash`, `llama-3.1-8b-instant`) are scored out of 100.
  3. `CandidateRanker` selects `gemini-2.5-flash` with the highest capability-to-cost ratio.

### Step 5 — LLM Streaming
* **File:** `backend/app/services/streaming.py`
* **Action:** `StreamingService` loads memory for `ui_session`, sends prompt to Google Gemini API, and streams SSE chunks: `data: {"token": "The "}\n\n`, `data: {"token": "capital "}\n\n`, `data: {"token": "is Paris."}\n\n`.

### Step 6 — Frontend Markdown Rendering
* **File:** `frontend/src/app/chat/page.tsx`
* **Action:** Reads SSE stream via `ReadableStreamDefaultReader` and renders `"The capital of France is Paris."` smoothly on screen.

---

# 22. Performance & Optimization Strategies

1. **Local Tokenization & Intent Classification:**
   * Intent classification runs entirely on local CPU via `SentenceTransformer` and in-memory `ChromaDB` (~5ms latency, $0 cost).
   * Token counts are calculated locally using `tiktoken` BPE tokenizer, avoiding pre-flight LLM calls.
2. **In-Process Monotonic TTL Caching:**
   * Benchmark and metric queries use an in-process dictionary cache (`ROUTING_CACHE_TTL_SECONDS=10`) in `BenchmarkService` and `MetricsService`, ensuring the routing hot path does not hammer PostgreSQL on every request.
3. **Decoupled Telemetry Ingestion via Redis Streams:**
   * Metric updates are published asynchronously to `routing:outcomes` and consumed by a background worker (`outcome_consumer.py`), preventing database write locks from slowing down user responses.
4. **Sliding Memory Context:**
   * Limits conversation history to the last 6 messages when prompting models to reduce token consumption and prevent rate limit exhaustion.
5. **Exact-Match & Semantic Caching:**
   * `SemanticCacheManager` intercepts duplicate queries and serves them directly from Redis without hitting external LLM APIs.

---

# 23. Security Analysis: Implemented vs. Potential Improvements

### Implemented Security Controls
* **Password Hashing:** Industry-standard `bcrypt` password hashing with salts.
* **Stateless JWT Authentication:** Signed tokens with configurable expiration (`HS256`).
* **Safe Math Tool:** `calculator.py` uses `numexpr.evaluate()` instead of Python's dangerous `eval()`.
* **CORS Middleware:** Configured with `CORSMiddleware` in `backend/app/main.py`.
* **Secrets Separation:** Environment variables loaded via `.env` and masked in all logs and frontend views.

### Potential Security Improvements & Risks
* **Python Execution Tool Risk (`backend/app/tools/python_executor.py`):**
  * *Current State:* Uses `exec()` directly in the host process environment.
  * *Recommendation:* In an enterprise deployment, this MUST be sandboxed inside an isolated Docker container, WebAssembly (WASM), or a gVisor sandbox to prevent Remote Code Execution (RCE).
* **In-Memory User DB in Auth API (`backend/app/api/auth.py`):**
  * *Current State:* `fake_users_db = {}` stores registered users in memory.
  * *Recommendation:* Persist users in PostgreSQL with an encrypted `users` table.
* **CORS Wildcard:**
  * *Current State:* `allow_origins=["*"]` allows all origins in development.
  * *Recommendation:* Restrict `allow_origins` to production domain URLs.

---

# 24. Testing Architecture

* **Framework:** `pytest` + `pytest-asyncio` + `httpx.AsyncClient`.
* **Fixtures (`backend/tests/conftest.py`):** Sets up isolated `AsyncClient` against `app.main:create_app` using an in-memory SQLite database.
* **Test Suites:**
  * `backend/tests/test_api_health.py`: Validates `/api/v1/health` status and response payload.
  * `backend/tests/test_cost_optimizer.py`: Tests `CostOptimizationAgent` token estimation and tier mapping across low, medium, and high complexity prompts.
* **Running Tests:**
  ```bash
  pytest backend/tests
  ```

---

# 25. Deployment Architecture

ModelRouter AI is fully containerized using **Docker Compose**:

```mermaid
graph TD
    subgraph DockerCompose ["Docker Compose Network"]
        direction TB
        FrontendCont["modelrouter_frontend (:3000)<br/>Next.js 14 Standalone"]
        BackendCont["modelrouter_backend (:8000)<br/>FastAPI / Python 3.12 / Uvicorn"]
        PostgresCont["modelrouter_postgres (:5432)<br/>PostgreSQL 15 Alpine"]
        RedisCont["modelrouter_redis (:6379)<br/>Redis Stack Server"]

        FrontendCont -->|HTTP API Requests| BackendCont
        BackendCont -->|SQLAlchemy asyncpg| PostgresCont
        BackendCont -->|Memory, Cache, Streams| RedisCont
    end

    HostUser["Host Machine / Browser"] -->|Port 3000| FrontendCont
    HostUser -->|Port 8000| BackendCont
```

### Launch Commands
```bash
# Boot the full stack with automatic build
docker compose up -d --build

# View logs
docker compose logs -f backend
```

---

# 26. "If I Modify This File..." Developer Cheat Sheet

| If You Want To Modify... | Start With This File | Related Files To Check |
| :--- | :--- | :--- |
| **Add a new AI model to the defaults** | `backend/app/main.py` (`lifespan`) | `backend/app/models/registry.py`, `backend/app/services/streaming.py` |
| **Change intent scoring weights** | `backend/app/config/routing_weights.yaml` | `backend/app/agents/routing/weight_generator.py` |
| **Add a new intent task category** | `backend/app/agents/intent/agent.py` (`ANCHORS`) | `backend/app/schemas/intent.py`, `backend/app/config/routing_weights.yaml` |
| **Tweak 100-point scoring formulas** | `backend/app/agents/routing/scoring_service.py` | `backend/app/agents/routing/model_selector.py` |
| **Change circuit breaker threshold** | `backend/app/config/settings.py` (`CIRCUIT_BREAKER_ERROR_THRESHOLD`) | `backend/app/agents/routing/capability_filter.py` |
| **Modify chat UI / Streaming display** | `frontend/src/app/chat/page.tsx` | `frontend/src/components/Sidebar.tsx` |
| **Add a new API endpoint** | `backend/app/api/` (create route file) | `backend/app/api/api_v1.py` (include router) |
| **Change database schema / models** | `backend/app/models/` | `backend/app/database/session.py`, `backend/alembic/` |

---

# 27. Identified Architectural Issues & Technical Debt

1. **In-Memory User Store in `backend/app/api/auth.py`:**
   * User registration and authentication use an in-memory dictionary `fake_users_db`. Restarting the backend wipes user accounts. Should be migrated to PostgreSQL ORM.
2. **Synchronous Tool Execution in `python_executor.py`:**
   * Executing arbitrary code using `exec()` directly in the main server process poses a security and stability risk.
3. **Hardcoded Admin Token Simulation:**
   * `frontend/src/app/chat/page.tsx` and `frontend/src/app/models/page.tsx` contain hardcoded JWT token strings for authorization headers instead of reading from a dynamic user auth context/cookie.

---

# 28. 5-Minute Developer Onboarding Summary

> **"What is ModelRouter AI?"**
> ModelRouter AI is an intelligent API Gateway sitting between users and multiple LLM providers (Google Gemini, OpenRouter, Groq). 

> **"How does a request flow?"**
> When a user sends a query from the Next.js frontend to `/api/v1/chat/stream`:
> 1. **Intent Classification:** A local CPU model (MiniLM in ChromaDB) classifies the prompt into a task category (e.g. `coding`, `math`, `chat`) in ~5ms.
> 2. **Capability & Tier Filtering:** The router eliminates inactive models, models with high error rates (circuit breaker), and models that don't match the required cost/complexity tier.
> 3. **100-Point Scoring:** Active models are scored out of 100 based on YAML-configured capability weights, Chatbot Arena scores, latency, error rates, and recent usage diversity.
> 4. **Bandit Selection:** An Epsilon-Greedy algorithm selects the winning model (or explores tied candidates).
> 5. **Streaming Execution:** The backend streams tokens back to the frontend over Server-Sent Events (SSE) using LangChain, with automatic failover to Google Gemini if the primary model fails.
> 6. **Async Telemetry:** Outcome metrics are published to Redis Streams and processed by a background worker to update historical metrics without slowing down the user.
