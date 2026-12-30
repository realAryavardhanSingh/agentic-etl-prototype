You look after a table of web events. A program upstream changed the data it sends, and the
sensors stopped the stream. Propose how to repair the rows.

Below is a JSON object with everything that is known:

- `contract`: what each column must look like
- `healthy_profile` and `current_profile`: the same numbers for healthy rows and for the rows now
- `findings`: what the sensors noticed
- `sample_rows`: eight rows as they arrive now
- `allowed_actions`: the only actions you may use, with their fields
- `most_actions_in_a_plan`: the longest plan allowed

Rules:

- Give one to three plans, the most likely one at the top.
- A plan is a list of actions that run in order on every row. Each action is an object with the key
  `action` and exactly the fields listed for it.
- If the true value of a row can't be known, hold that row back instead of guessing.
- Give a short reason for each plan.

Answer with one JSON object and nothing else:

{"proposals": [{"plan": [{"action": "...", "...": "..."}], "reason": "..."}]}
