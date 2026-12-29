#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d /tmp/airtube-smoke.XXXXXXXX)
export HOME=$work AIRTUBE_SOCKET=$work/run/bus.sock AIRTUBE_DATA_DIR=$work/data AIRTUBE_DISABLE_NATIVE_DELIVERY=1
unset AIRTUBE_AGENT AIRTUBE_HARNESS
unzip -q dist/airtube-linux-x86_64.mcpb -d "$work/bundle"
tar xzf dist/airtube-linux-x86_64.tar.gz -C "$work"
npm install --prefix "$work/js" --ignore-scripts --no-audit --no-fund --offline "$PWD"/dist/veryviolet-airtube-*.tgz
"$work/js/node_modules/.bin/airtube" --version
cd "$work"; cmp airtube bundle/server/airtube; test -x bundle/server/airtube
./airtube daemon >server.log 2>&1 & pid=$!
trap 'kill "$pid" 2>/dev/null || :; wait "$pid" || :; rm -rf "$work"' EXIT
for n in {1..100}; do [[ -S $AIRTUBE_SOCKET ]] && break; sleep .05; done
./airtube --no-autostart send @reviewer hello --data '{"test":true}' --file LICENSE
./airtube --no-autostart inbox --agent reviewer | grep hello
./airtube --no-autostart install codex --dry-run
timeout 12 python3 - <<'PYTHON'
import subprocess, json
with subprocess.Popen(['bundle/server/airtube','--no-autostart','mcp'], stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as proc:
    def send(method,params,req_id=None):
        msg={'jsonrpc':'2.0','method':method,'params':params}
        if req_id is not None: msg['id']=req_id
        print(json.dumps(msg),file=proc.stdin,flush=True)
        if req_id is None: return
        reply=json.loads(proc.stdout.readline())
        assert reply['id']==req_id and 'result' in reply, reply
        return reply['result']
    info=send('initialize',{'protocolVersion':'2025-03-26','capabilities':{},'clientInfo':{'name':'smoke','version':'1'}},1)
    assert info['serverInfo']['name']=='airtube',info
    send('notifications/initialized',{})
    tools=send('tools/list',{},2)['tools']
    assert {'airtube_send','airtube_register','airtube_inbox'} <= {t['name'] for t in tools}
    print('MCP OK:',len(tools),'tools')
PYTHON
