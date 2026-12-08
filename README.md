# Telegram AI business agent

A personal AI assistant that runs a small company's day-to-day admin through Telegram, by text or voice. It has been in daily production use for months, running my own companies.

## What it does

- **E-mail across several Gmail accounts:** reads, searches, summarises and replies (two-step sending with confirmation), and watches inboxes for what needs action: bank alerts, government letters, overdue payments, domain renewals.
- **Invoices:** finds invoices in e-mail and attachments, identifies supplier, number and amount, tracks paid and unpaid status and exports corrections for the accountant.
- **Calendar and reminders:** Google Calendar events, recurring reminders, snoozing, time zones and DST handled correctly.
- **Daily brief:** a morning summary of the calendar, tasks, invoices and important mail.
- **Orders:** pulls web orders from the MS Gates site through a secure at-least-once queue and handles supplier orders.
- **Safety guards:** a policy layer that stops the agent from claiming actions it did not do, and self-correction when the user objects.

## How it works

- Python, python-telegram-bot, SQLite
- LLM router that picks the right tool for each message, with tool descriptions and guardrails
- Google OAuth (Gmail, Calendar) with token locking for safe concurrent access
- Runs as a systemd service on a Linux VPS (`agent.service`)

## Tests

The project has 80+ test files, including a ground-truth evaluation set for the router. They are kept private because they are built from patterns in real mailboxes.

## Configuration

Copy `.env.example` to `.env` and fill in your own keys and accounts. Account names, banks and suppliers in this public copy are replaced with example values.

## How it was built

Designed and built by Sebastian Dymarkowski, working AI-native with Claude as a coding partner. Most of the rules come from real use: every correction I made in daily work became a rule or a test.

Contact: [buzzwind.ai](https://buzzwind.ai)
