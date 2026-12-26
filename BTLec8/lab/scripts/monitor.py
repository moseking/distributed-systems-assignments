"""Small stepped monitor backed only by real coordinator/replica TCP requests."""
import json
from pathlib import Path
import sys
import tkinter as tk
from tkinter import ttk
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from launcher import Cluster, ROOT

def run_monitor():
    root = tk.Tk()
    try:
        with Cluster(gossip_enabled=False) as cluster:
            run_window(root, cluster)
        assert all(p.poll() is not None for p in cluster.processes.values())
    finally:
        root.destroy()


def run_window(root, cluster):
    root.title('Lecture 08 - Live TCP Quorum and Gossip Monitor')
    root.geometry('1240x850+20+20'); root.configure(bg='#edf2f7')
    stage=0; history=[]; outcomes={'manifest':cluster.manifest()}; deletion=None
    ttk.Label(root,text='LECTURE 08  |  QUORUM + GOSSIP + TOMBSTONES',font=('Segoe UI',19,'bold')).pack(pady=(14,4))
    ttk.Label(root,text='Five independent replica processes + one version coordinator | Actual TCP localhost requests',font=('Segoe UI',11)).pack()
    title=ttk.Label(root,font=('Segoe UI',14,'bold')); title.pack(pady=10)
    config_label=ttk.Label(root,font=('Consolas',12)); config_label.pack()
    states=tk.Text(root,height=9,width=118,font=('Consolas',11),bg='white',relief='flat',padx=12,pady=12)
    states.pack(pady=10)
    events=tk.Text(root,height=25,width=135,font=('Consolas',10),bg='#15273a',fg='#e8f1f9',padx=12,pady=10)
    events.pack()
    titles=['Five independent replicas running','Quorum configuration validated','Write quorum committed',
            'Read quorum selects highest version','Stale replicas verified through TCP','Push-pull gossip S3 to S4',
            'Missing update applied at stale replica','DELETE committed as version 2',
            'Tombstone record retained as metadata','Tombstones transferred over gossip sockets',
            'Read after DELETE returns DELETED','All five logical states converged',
            'Three replicas stopped - write quorum fails','Executed unit and five-process integration test results']

    def log(actor,message): history.append(f'[{actor}] {message}')
    def refresh():
        status=cluster.request({'op':'status'})
        title.configure(text=f'{stage+1:02d}  {titles[stage]}')
        config_label.configure(text=f'NR={status["nr"]} NW={status["nw"]} N=5 | NR+NW>N: {status["rules"]["read_write_overlap"]} | NW>N/2: {status["rules"]["write_write_overlap"]} | Converged={status["converged"]}')
        states.configure(state='normal'); states.delete('1.0','end')
        for name,s in status['states'].items():
            if 'unavailable' in s:
                line=f'{name}  OFFLINE | owned PID={cluster.processes[name].pid}'
            else:
                r=s['records'].get('user1'); text='MISSING Ver 0' if not r else f'{"DELETED" if r["is_tombstone"] else repr(r["value"])} Ver {r["version_number"]} tombstone={r["is_tombstone"]}'
                line=f'{name}  PID={s["pid"]:<7} TCP={cluster.config.endpoints[name][1]}  user1={text}'
            states.insert('end',line+'\n')
        states.insert('end',f'Coordinator PID={cluster.processes["COORDINATOR"].pid}; stores are independent; gossip mode=manual for observation\n')
        states.configure(state='disabled')
        events.configure(state='normal'); events.delete('1.0','end'); events.insert('end','\n'.join(history[-23:])); events.configure(state='disabled')
        outcomes[f'{stage+1:02d}']={'status':status,'history':list(history)}
        (ROOT/'logs'/'monitor_results.json').write_text(json.dumps(outcomes,indent=2),encoding='utf8')
        (ROOT/'logs'/'monitor_trace.log').write_text('\n'.join(history)+'\n',encoding='utf8')

    def advance():
        nonlocal stage,deletion
        if stage==0:
            status=cluster.request({'op':'status'}); assert status['rules']['safe']
            log('CONFIG',f'NR=3 NW=3: 3+3=6>5; 3>2.5. Both rules PASS')
        elif stage==1:
            w=cluster.request({'op':'write','key':'user1','value':'Bob'}); assert w['committed'] and len(w['acks'])==3
            log('WRITE',f'Actual ACKs {w["acks"]}; committed={w["committed"]}; version={w["record"]["version_number"]}')
        elif stage==2:
            r=cluster.request({'op':'read','key':'user1','targets':['S4','S5','S1']}); assert r['record']['value']=='Bob'
            log('READ',f'Votes {[(k,v["version_number"] if v else 0) for k,v in r["responses"].items()]} -> Bob Ver 1')
        elif stage==3:
            status=cluster.request({'op':'status'}); assert not status['states']['S4']['records'] and not status['states']['S5']['records']
            log('STALE','S4=missing v0; S5=missing v0. Data read through their actual sockets.')
        elif stage==4:
            r=cluster.node('S3',{'op':'gossip','peer':'S4'}); assert 'user1' in r['missing_push']
            log('GOSSIP',f'S3 <-> S4: digest compared; missing={r["missing_push"]}; sent={r["sent"]}; received={r["received"]}')
        elif stage==5:
            r=cluster.node('S4',{'op':'read','key':'user1'}); assert r['record']['value']=='Bob'
            cluster.node('S3',{'op':'gossip','peer':'S5'})
            log('SYNC','S4 and S5 now hold Bob v1 after real missing-record transfers')
        elif stage==6:
            deletion=cluster.request({'op':'delete','key':'user1'}); assert deletion['committed'] and deletion['record']['version_number']==2
            log('DELETE',f'Committed tombstone v2; ACKs={deletion["acks"]}')
        elif stage==7:
            r=cluster.node('S1',{'op':'read','key':'user1'})['record']; assert r['is_tombstone'] and r['value'] is None
            log('METADATA',f'key=user1 value=null version={r["version_number"]} is_tombstone={r["is_tombstone"]} operation={r["operation_type"]}')
            log('SAFETY','Full tombstone retained; old Bob v1 cannot override delete v2')
        elif stage==8:
            for peer in ['S4','S5']:
                r=cluster.node('S3',{'op':'gossip','peer':peer}); log('GOSSIP',f'DELETE v2 -> {peer}: {r}')
        elif stage==9:
            r=cluster.request({'op':'read','key':'user1','targets':['S4','S5','S1']}); assert r['status']=='DELETED'
            log('READ',f'Status={r["status"]}; metadata tombstone={r["record"]["is_tombstone"]}; value=null')
        elif stage==10:
            s=cluster.request({'op':'status'}); assert s['converged']
            assert all(n['records']['user1']['is_tombstone'] for n in s['states'].values())
            log('CONVERGENCE','Five TCP snapshots have identical logical state: DELETED v2')
        elif stage==11:
            for name in ['S3','S4','S5']: cluster.stop_node(name)
            r=cluster.request({'op':'write','key':'user1','value':'Unconfirmed'})
            assert not r['committed'] and len(r['acks'])==2
            log('FAILURE',f'Unique ACKs={r["acks"]}; 2<3; committed=False; outcome={r["outcome"]}')
            log('NOTE','Partial local writes can remain; client receives no commit confirmation.')
        elif stage==12:
            report = ROOT/'logs'/'test_results.json'
            if not report.is_file():
                log('TEST','No saved test suite. Run python -B tests/run_tests.py first.')
                refresh()
                return
            data=json.loads(report.read_text(encoding='utf8'))
            log('TEST',f'Actual executed suite TOTAL={data["total"]} PASS={data["pass"]} FAIL={data["fail"]}; UTC={data["utc"]}')
            for tid in ['T06','T07','T19','T22','T33','T34','T41','T44','T55','T60']:
                t=next(t for t in data['tests'] if t['id']==tid); log('TEST',f'{tid} {t["objective"]}: {t["status"]}')
        else: return
        stage+=1; refresh()

    ttk.Button(root,text='Next actual TCP operation',command=advance).pack(pady=10)
    log('SYSTEM','Started five independent replica processes; every displayed state is queried over TCP.')
    refresh()
    root.protocol('WM_DELETE_WINDOW',root.quit)
    root.mainloop()


if __name__=='__main__': run_monitor()
