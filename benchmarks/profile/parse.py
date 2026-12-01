#!/usr/bin/env python3
"""Summarize strace -ttt -T -yy logs from main.go; raw logs remain untouched."""
import argparse, json, re, statistics
from pathlib import Path

CALL = re.compile(r'^(?:\d+\s+)?(\d+\.\d+)\s+.*?\b(fsync|fdatasync|rename|renameat|renameat2|openat|write|pwrite64)\((.*)\)\s+=.*?<([0-9.]+)>\s*$')
UNFINISHED = re.compile(r'^(\d+)\s+(\d+\.\d+)\s+.*?\b(fsync|fdatasync)\((.*)<unfinished \.\.\.>')
RESUMED = re.compile(r'^(\d+)\s+(\d+\.\d+)\s+<\.\.\. (fsync|fdatasync) resumed>\).*?<([0-9.]+)>')
MARK = re.compile(r'PROFILE_(BEGIN|END)\s+(\d+)\s+(\d+)')

def percentile(values, p):
    a=sorted(values)
    return a[min(len(a)-1, round((len(a)-1)*p))] if a else 0

def scan(path, windows=()):
    sums={}; events=[]; pending={}
    with open(path,errors='replace') as f:
        for line in f:
            u=UNFINISHED.match(line)
            if u: pending[u[1]]=(u[3],u[4]); continue
            z=RESUMED.match(line)
            if z and z[1] in pending:
                name,args=pending.pop(z[1]); stamp=float(z[2]); sec=float(z[4])
                key=classify(name,args); item=sums.setdefault(key,{'count':0,'seconds':0.0,'max_seconds':0.0}); item['count']+=1; item['seconds']+=sec; item['max_seconds']=max(item['max_seconds'],sec); events.append((stamp-sec,stamp,key,args)); continue
            m=CALL.match(line)
            if not m: continue
            stamp=float(m[1]); name=m[2]; args=m[3]; sec=float(m[4]);
            key=classify(name,args)
            item=sums.setdefault(key,{'count':0,'seconds':0.0,'max_seconds':0.0})
            item['count']+=1; item['seconds']+=sec; item['max_seconds']=max(item['max_seconds'],sec)
            events.append((stamp,stamp+sec,key,args))
    for w in windows:
        start,end=w['start'],w['end']; row={'edit':w['edit'],'syscalls':{}}
        for a,b,key,args in events:
            # strace syscall interval overlaps the wall interval; each syscall is
            # serialized within its traced process, but server/client overlap.
            if a < end and b > start:
                x=row['syscalls'].setdefault(key,{'count':0,'seconds':0.0}); x['count']+=1; x['seconds']+=max(0,min(b,end)-max(a,start))
        w['trace']=row
    return sums

def classify(name,args):
    key=name
    if name in ('fsync','fdatasync'):
        if 'state.json' in args or '/.sefo/state.0' in args or '/.sefo/state.1' in args or '/.sefo/.sefo-tmp-' in args: key='client_state_file_'+name
        elif '/.sefo>' in args or args.rstrip().endswith('/a>') or args.rstrip().endswith('/b>'): key='client_directory_'+name
        elif 'note-' in args: key='note_'+name
        elif '.sefo-tmp-' in args: key='client_note_file_'+name
        elif 'sefo.db' in args or 'wal' in args.lower(): key='sqlite_'+name
        else: key='other_'+name
    return key

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('directory'); a=ap.parse_args(); d=Path(a.directory)
    marks={};
    for line in (d/'markers.log').read_text().splitlines():
        m=MARK.search(line)
        if m: marks.setdefault(int(m[2]),{})[m[1].lower()]=int(m[3])/1e9
    wins=[{'edit':i,'start':x['begin'],'end':x['end']} for i,x in sorted(marks.items()) if 'begin' in x and 'end' in x]
    cw=[dict(x) for x in wins]; sw=[dict(x) for x in wins]
    client=scan(d/'client.strace',cw); server=scan(d/'server.strace',sw)
    per=[]
    for c,s in zip(cw,sw): per.append({'edit':c['edit'],'start':c['start'],'end':c['end'],'client_syscalls':c.get('trace',{}).get('syscalls',{}),'server_syscalls':s.get('trace',{}).get('syscalls',{})})
    edits=[json.loads(line) for line in (d/'edits.jsonl').read_text().splitlines() if line.strip()]
    timing={k:{'median_ms':statistics.median(x[k] for x in edits),'p95_ms':percentile([x[k] for x in edits],.95)} for k in ('WriteMillis','SourceSyncMillis','ReceiverSyncMillis','TotalMillis')} if edits else {}
    result={'trace_directory':str(d.resolve()),'marker_edits':len(wins),'traced_wall_timing_ms':timing,'client_syscalls_total':client,'server_syscalls_total':server,'per_edit_trace_overlaps':per}
    (d/'summary.json').write_text(json.dumps(result,indent=2)+'\n'); print(json.dumps(result,indent=2))
if __name__=='__main__': main()
