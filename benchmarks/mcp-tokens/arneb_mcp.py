"""A minimal MCP stdio client for `arneb mcp`."""
import json, os, subprocess

ARNEB = os.environ.get("ARNEB_BIN", "arneb")

class Mcp:
    def __init__(self, args):
        self.p=subprocess.Popen([ARNEB, 'mcp', *args],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
        self.i=0
        self.req("initialize",{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}})
        self.send({"jsonrpc":"2.0","method":"notifications/initialized"})
    def send(self,m):
        self.p.stdin.write(json.dumps(m)+"\n"); self.p.stdin.flush()
    def req(self,m,params):
        self.i+=1; self.send({"jsonrpc":"2.0","id":self.i,"method":m,"params":params})
        # Skip anything that is not this request's reply (stdout should
        # carry only MCP messages, but a stray line must not break the run).
        while True:
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError("arneb mcp exited")
            try:
                reply = json.loads(line)
            except ValueError:
                continue
            if reply.get("id") == self.i:
                return reply
    def call(self,name,args):
        return self.req("tools/call",{"name":name,"arguments":args})["result"]
    def close(self): self.p.kill()
