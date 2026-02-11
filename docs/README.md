# Prompt Library

Reusable prompts, templates, and process documents for AI-assisted development.

## Structure

```
docs/
├── SENIOR_ENGINEER_PROMPT.md   # Mindset: how to think (universal)
├── WORKFLOW_ORCHESTRATION.md   # Process: how to work (universal)
├── AGENTS_code_project.md      # Project-specific agent instructions
├── GITHUB_SETUP.md             # GitHub bootstrap and automation
├── README.md                   # This file
├── lessons.md                  # Lessons learned (project-specific)
├── todo.md                     # Task tracking (project-specific)
└── ITERATION_LOG.md            # Change log (project-specific)
```

## How to Use

### For AI Agents
Read in this order:
1. `SENIOR_ENGINEER_PROMPT.md` — behavioral principles
2. `WORKFLOW_ORCHESTRATION.md` — process mechanics
3. `AGENTS_code_project.md` — project-specific context
4. `../CLAUDE.md` — technical details

### For Humans
- Check `todo.md` for current priorities
- Check `ITERATION_LOG.md` for recent changes
- Check `lessons.md` for known gotchas

## Document Hierarchy

```
SENIOR_ENGINEER_PROMPT.md  →  Timeless principles (rarely changes)
         ↓
WORKFLOW_ORCHESTRATION.md  →  Process mechanics (rarely changes)
         ↓
AGENTS_code_project.md     →  Project-specific context (changes often)
         ↓
CLAUDE.md (project root)   →  Technical details (changes often)
```

Agents read in this order. Generic principles flow down, project specifics stay local.

## Origin

Documentation framework adapted from:
- `substation-data-project` — mature code project with Excel-to-KML pipeline
- `audio-restorer` — mature code project with 44+ iterations
