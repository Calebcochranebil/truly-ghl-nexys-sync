import json,os
s=json.load(open('data/c3_state.json')); p=json.load(open('data/c3_plan_slim.json'))
left=[c for c in p['cards'] if c['contactId'] not in s['opp']]
print(f"cards in state: {len(s['opp'])} of {len(p['cards'])}; remaining {len(left)}")
if not left: open('data/C3_DONE','w').write('done\n')
