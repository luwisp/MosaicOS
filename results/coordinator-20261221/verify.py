"""Read-only checks on the December 21 coordinator run. No network or credentials."""
import json
from pathlib import Path

base = Path(__file__).resolve().parent
def load(name):
    return json.loads((base / (name + '.json')).read_text())

tasks = {t['task_id']: t for t in load('tasks')}
remote = load('remote')['tasks']
assert len(remote) == 5
for t in remote:
    assert all(tasks[t['task_id']][k] == v for k, v in t.items())
    assert t['state'] == 'completed'

relay = load('relay')
assert len(relay) == 8 and all(x['status'] == 200 for x in relay)
for rid, idx in [('887034a67c', 1), ('b7dcb9815d', 7)]:
    r = load('saved-coord-' + rid)
    a, b = r['steps']
    if idx == 1:
        first = load('coord-887034a67c')['steps'][1]
        assert first['session_id'] == b['session_id'] and first['task_id'] != b['task_id']
        assert tasks[first['task_id']]['turn'] == 1 and tasks[b['task_id']]['turn'] == 2
        assert b['output'] == '无上下文' and b['handoff']['summary'] == first['output']
        b = first
    assert r['status'] == 'completed' and b['depends_on'] == [a['step_id']]
    assert a['finished_at'] <= b['started_at']
    assert (a['assigned_node'], b['assigned_node']) == ('b', 'c')
    assert a['handoff']['source'] == 'mcp' and a['handoff']['actor'] == 'coder'
    approval = load('approval-' + a['task_id'])
    assert approval['level'] == 'L2' and approval['argv'][:2] == ['mcp', 'complete_step']
    data = a['handoff']['handoff_data']
    assert json.loads(approval['argv'][2])['handoff_data'] == data
    assert json.dumps(data, ensure_ascii=False) in relay[idx]['prompt']
    assert relay[idx]['response'] == tasks[b['task_id']]['result']['text']
    if idx == 1:
        assert data['amount'] == 695 and data['code'] == '4827'
        assert '4827' not in r['prompt'] and '4827' in b['output'] and '695' in b['output']
    else:
        assert data['net_income_yuan'] == 281 and data['refund_count'] == 1
        assert '281' in b['output'] and '1笔' in b['output']
assert load('sdk')['advertised']['status']['state'] == 'completed'
assert relay[5]['response'].strip() == 'MOSAIC53'
u = [x['usage'] for x in relay] + [
    t['result']['usage'] for t in tasks.values()
    if '/coder#' in t['target'] and t['state'] == 'completed'
]
counts = [sum(x[k] for x in u) for k in ('prompt_tokens', 'completion_tokens')]
assert counts == [14310, 1263]
print('Verified remote receipts, two MCP handoffs, SDK response and token counts', counts)
d = load('checks')
assert d['cancel']['status'] == 'canceled' and d['removed']
assert d['capacity']['status'] == 'completed' and not any(c['hw_ok'] for c in d['capacity']['steps'][0]['candidates'])
assert d['sync_after_failure']['status'] == 'completed' and not d['sync_after_failure']['steps'][0]['output']
assert relay[2]['response'].strip() == '无上下文'
assert load('default')[0]['steps'][0]['error'] == 'APPROVAL_TIMEOUT'
print('Confirmed recorded failures: missing context, infeasible dispatch, empty sync, default routing')
