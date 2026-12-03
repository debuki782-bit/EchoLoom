[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# EchoLoom

![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)
![License 0BSD](https://img.shields.io/badge/license-0BSD-lightgrey)
![Storage SQLite](https://img.shields.io/badge/storage-local%20SQLite-informational)

**A self-hosted AI agent and chat bot runtime with layered SQLite long-term memory, built on Google ADK (Gemini & OpenAI) and live-validated on Windows WeChat PC 4.x (`4.1.10.27` / `4.2.1.11`).**

Wiring a model API to a chat webhook takes a few dozen lines of code. Keeping that agent running in DMs and group chats for weeks—without replying twice after a network hiccup, sending stale drafts after a follow-up message arrives, getting misled by a renamed group nickname, or letting memory and API spend drift—is mostly systems work. EchoLoom is built around those constraints.

Currently, **real-client integration has been live-validated only on Windows WeChat PC 4.x** via an optional external hook adapter (no upstream hook source or WeChat binaries are distributed in this repository; see [`hooks/`](hooks/wechat-4.2.1.11/README.md)). Decoupled connector implementations for Webhook, Telegram, Feishu / Lark, and Discord also exist behind `ChannelConnector` and pass unit tests, but have not yet been verified against live accounts.

All state (messages, media, memory, audit logs, and credentials) stays on local disk in SQLite and a gitignored `.local/` vault.

---

## Architecture Overview

```mermaid
flowchart LR
    WX["WeChat PC 4.x Hook / Connector"] -->|Events| ING["Ingress :8080"]
    ING -->|BEGIN IMMEDIATE| INBOX[("SQLite WAL Inbox")]
    INBOX --> WRK["Worker: Context Builder + Layered Memory"]
    WRK --> ADK["Google ADK (Gemini / OpenAI) + Tools"]
    ADK --> OUT["Idempotent Outbound + Ledger"]
    OUT --> WX
    WRK <--> WB["Local Workbench :8767"]
```

- **Decoupled two-process mode**: `Ingress` handles loopback HTTP callbacks (`:8080`) with zero LLM SDK imports, while `Worker` claims queued batches atomically so restarts do not drop inbound messages.
- **Multimodal & tool support**: Native image understanding, image generation, outbound image/file sending, voice transcription, and workspace/PDF reading under explicit tool controls.

---

## How It Handles Real Messaging Edge Cases

| Situation | Mechanism in EchoLoom |
|---|---|
| User sends multiple short messages in a row, or adds context while the model is still thinking | Persisted SQLite WAL inbox with quiet-window batching; a freshness gate holds stale auto-replies if newer human input arrives mid-inference. |
| Group chats where replying to every line feels noisy | Optional pre-turn decision classifier (`reply` / `concise` / `no_reply` / `multi_turn`) plus multi-bubble delivery with natural pacing and short follow-up timers. |
| Network drops, timeouts, or process restarts | Crash-recoverable inbox, outbound receipt ledger with `1+3` bounded retries, and transactional tool-mutation deduplication (`agent_tool_mutations`). |
| Untrusted group participants changing display names to spoof identity | Human-managed remarks (`sender_profiles`) are read-only to the agent; self-selected nicknames matching sensitive relationship terms are masked automatically; stored memories carry explicit `untrusted_*` labels. |
| Memory growth, stale reminders, and hallucinated self-maintenance | Layered SQLite memory with foreign-key provenance to `source_messages`, bounded working memory (`event_book`), Top-40 `fact_key` index for on-demand lookup, and optional `EpisodeMemory` vector recall + offline consolidation ("Dreaming"). |
| Idle background tasks wasting tokens when nothing happened | Stepped idle backoff (`30m` → `90m` → `3h` → `6h`, capped at 10 runs / 24h) backed by a deterministic SQL delta snapshot; quiet windows exit without extra queries, and new inbound messages preempt idle work immediately. |
| Unattended API cost spikes | Daily micro-USD budget ledger split by account, text model, image reading, and image generation, alongside session rollover and prompt-cache lifecycle management. |

---

## Memory Architecture

Rather than pushing every chat line into a single vector store, EchoLoom splits memory by retrieval pattern and retention lifecycle:

- **Message archive (`source_messages`)**: Durable source of truth with media metadata (images, voice transcripts, file summaries) and platform message IDs for exact quote resolution.
- **Contact profiles & tags (`sender_profiles`, `sender_memories`, `sender_tags`)**: Separates human-owned remarks from agent-gathered notes and timestamped tag diffs.
- **Entity dictionary (`entity_terms`)**: Deterministic word-boundary regex matching for group slang, aliases, and project codenames where embeddings frequently miss.
- **Long-term facts (`user_facts`)**: Versioned key-value facts anchored to `source_messages`. Only the 40 most recently updated `fact_key` names are injected as a compact directory; full bodies are fetched on demand via `search_user_memory`.
- **Cross-chat event book (`event_book`)**: Bounded working memory shared across conversations (4 high-priority slots, mandatory exit conditions, automatic 72-hour staleness flags for ordinary items).
- **Optional episodic vector memory (`episode-memory.sqlite3`)**: Enabled via `ECHOLOOM_EPISODE_RAG=1` for fuzzy recall beyond the recent message window, automatically excluding episodes whose source messages are already visible in context and consolidating bloated conversations (`>= 12` entries) offline during idle cycles.

---

## Local Workbench (`echoloom dashboard`)

EchoLoom includes a zero-build, loopback-only web workbench (`127.0.0.1` / `localhost`, strict CSP, same-origin mutation guard) for inspecting and correcting runtime state without touching SQLite manually:

- **Conversations & Traces**: Read-only timeline of batched inputs, model requests, tool calls, and delivery receipts, with JSONL export.
- **Tool Controls**: Enable or disable registered main-chat and idle tools live.
- **Contact Profiles**: Edit human-owned `Remark` names, inspect fragmentation warnings (`>= 8` notes), and add or remove tags and `sender_memories`.
- **Memory Library**: Browse, search, trace back to original source messages, edit inline, or delete `user_facts` (with Top-40 index visibility), `event_book` items (with slot quotas and 72h flags), `entity_terms`, `annotations`, and `episodes`. Structured memory edits go through `MemoryStore` / `EventBook` to preserve revision and audit history, while deleting an episode removes it from `episode-memory.sqlite3`.

---

## Channel Support & Isolation

Core runtime logic never imports a platform SDK. Every messaging integration sits behind [`ChannelConnector`](src/echoloom/connectors/base.py), and downward module dependencies across explicit architectural layers are enforced by AST tests in [`tests/test_architecture_boundaries.py`](tests/test_architecture_boundaries.py).

| Channel | Factory | Status | Capabilities |
|---|---|---|---|
| WeChat PC 4.x Hook | `echoloom.connectors.wechat_hook:WeChatHookConnector` | **Live-validated** (`4.1.10.27`, `4.2.1.11`) | Group & DM text, @mentions, quotes, image/file send & receive, original image CDN download, voice, Bilibili card / pat extension. Built locally via patches in [`hooks/wechat-4.2.1.11`](hooks/wechat-4.2.1.11/README.md) or [`hooks/wechat-4.1.10.27`](hooks/wechat-4.1.10.27/README.md). |
| Webhook | `echoloom.connectors.webhook:WebhookConnector` | Implemented (unit-tested only) | HTTP JSON ingress, Bearer / HMAC-SHA256 verification, SSRF checks, outbound push |
| Telegram | `echoloom.connectors.telegram:TelegramConnector` | Implemented (unit-tested only) | Secret-token verification, text/photo/voice/reply parsing, Bot API delivery |
| Feishu / Lark | `echoloom.connectors.feishu:FeishuConnector` | Implemented (unit-tested only) | Event v2, challenge & signature validation, tenant token cache, media support |
| Discord | `echoloom.connectors.discord:DiscordConnector` | Implemented (unit-tested only) | Attachment & reply parsing, Bot REST delivery |

---

## Quickstart

Requires Python 3.12+.

```bash
# 1. Install in editable mode
pip install -e .

# 2. Initialize the gitignored local vault (.local/runtime.toml, sources.toml, models.toml)
echoloom init

# 3. Configure a model API key (on Windows you can also use `echoloom credentials store`)
export GOOGLE_API_KEY="your-key"    # or OPENAI_API_KEY

# 4. Start the local runtime (loopback HTTP Ingress + Worker)
echoloom serve

# 5. Send a local test event from another terminal
echoloom send --text "Hello EchoLoom"
```

Common operations:

```bash
echoloom serve --role ingress   # Run HTTP ingress and LLM worker as separate processes
echoloom serve --role worker
echoloom dashboard              # Start the local trace & memory workbench
echoloom vault audit            # Verify .local/ isolation and confirm no secrets are tracked in git
```

For Windows WeChat PC 4.x hook setup and local patch build instructions, see [WeChat 4.2.1.11 Guide](hooks/wechat-4.2.1.11/README.md) or [WeChat 4.1.10.27 Guide](hooks/wechat-4.1.10.27/README.md). Models for chat, memory extraction, media understanding, and optional decision gating can be swapped without code changes in `.local/models.toml` or via environment variables.

---

## Documentation

- [WeChat PC 4.2.1.11 Hook Guide](hooks/wechat-4.2.1.11/README.md)
- [WeChat PC 4.1.10.27 Hook Guide](hooks/wechat-4.1.10.27/README.md)
- [Current 5-Layer Architecture](docs/architecture/current-architecture.md)
- [Connectors & Multi-Source Ingress](docs/connectors-and-sources.md)
- [Model Roles & Profiles](docs/agent-profile-config.md)
- [Decision Model Config](docs/jev-strategy.md)
- [Pricing & Budget Audit](docs/pricing-audit.md)
- [CLI & Operations](docs/commands.md)

## License

[0BSD](LICENSE)
