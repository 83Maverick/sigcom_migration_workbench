# SMW UI text style

Use these rules for every screen, so SMW reads like one product.

## Case

| Element | Case | Example |
|---|---|---|
| Page titles, card and section headings, group headers | Title Case | Field Mapping & Transformations |
| Buttons, tabs, segmented controls, filter chips | Title Case | Test Connection, Sources, Targets |
| Field labels, column headers, summary keys, tiles | Title Case | Target External ID Field |
| Status badges | Title Case | Not Tested, Live, Dry Run |
| Help text, descriptions, hints, placeholders | Sentence case | Runs at the source; only the selected rows are extracted. |
| Messages, toasts, activity entries, checklist items | Sentence case | Fields matched, Password changed |

Title Case keeps these short words lowercase unless they come first or last: a, an, the, and, or, nor, but, of,
in, on, at, to, by, as, per, via, vs, for, from, with, into, than. Text in parentheses keeps its own case:
`Clean Number (currency, separators)`.

Always write these terms the same way: ID, API, SQL, CSV, URL, JSON, YAML, LOV, UUID, Sign-In, External ID.

## Wording

- Labels are nouns or short phrases, not questions. Write "Source", not "What do you want to extract?".
  Only real yes/no confirmations end in "?" (Delete Table?, Quit SMW?).
- Write in a neutral voice. Don't use "you", "we", "your", greetings or jokes.
  Write "Run the Extract again to recreate it", not "You can create it again by running the Extract again".
- Use complete sentences with full stops, not " - " joins.
  Write "No column list available. All columns will be extracted.".
- Say "Select" for UI actions, not "Click".
- Don't put emoji or decorative symbols in buttons. "…" is only for actions that open a dialog (Save…, Load to Target…).
- Placeholders are brief but still useful: one line of sentence case that shows what to type and any rule users
  would otherwise get wrong (`New password (min. 8 characters)`, `SELECT id, name FROM account WHERE status = 'Active'`).
  Longer explanations go in the hint below the field.
- Don't ask for something SMW can detect, such as a table's primary key.
- Name a list filter by its result (Sources, Targets), not by a capability (Can be a source).

## Connection forms

Connector parameter labels (`param(...)` in `sigcom/connectors`) follow the same Title Case rule. Put an
explanation in `help=`, not in the label: use "Burst Pause Threshold" with help text, not
"Pause when burst calls left <".
