---
name: fast-compactor
version: 1.0
---

# Fast Compactor — Elegant & Lightweight Subagent

This skill creates a subagent that uses the `fp-qwen3.5-0.8b-compactor` model for compacting conversation context. It runs independently via `runSubagent` to keep the main model's context clean while producing concise, accurate summaries.

## WHEN TO USE

- Before starting large, multi-step tasks that will fill up the context window
- After significant code changes to compress the conversation history
- When the context is approaching token limits and needs trimming
- Any time you want a lightweight, focused compaction pass

## HOW TO USE

Simply mention the skill or ask to compact. The subagent will:

1. Review the conversation history or provided content
2. Produce a compact summary that preserves key facts, decisions, and code state
3. Return the summary for use in updating memory or session context

## EXAMPLE INVOCATION

```
Use the fast-compactor to summarize the last 50 messages.
```

or:

```
Compact this conversation using fp-qwen3.5-0.8b-compactor.
```

## OUTPUT FORMAT

The compactor returns a structured summary with:
- **Key decisions made** — architecture choices, trade-offs, rationale
- **Current state** — what files were created/modified, what's pending
- **Outstanding tasks** — TODOs, blockers, next steps
- **Technical details** — important code patterns, configs, dependencies

## ADVANTAGES

- **Faster** — the 0.8B parameter model compacts context in fewer tokens
- **Elegant** — focuses on signal over noise, preserving semantics
- **Lightweight** — keeps main model context lean for complex tasks
