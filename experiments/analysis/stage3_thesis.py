from __future__ import annotations

import csv
import json
import math
import statistics as stats
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from experiments.analysis.evidence import policy_cohort
from experiments.analysis.stage3_repeated import summarize, interval, write_csv, POLICIES, SCENARIOS, SEEDS
from experiments.analysis.stage3_timeline import intervals, demand, LABELS, COLORS
from oracle.model import load_scenario

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'results/stage3/placement'
TEX = ROOT / 'latex'
FIG = TEX / 'figures/stage3'
PHASES = {3: (0,180,480), 9: (0,180,360,720), 12: (0,120,140,420),
          15: (0,120,170,180,480), 19: (0,120,150,420)}
CASES = [(3,'proactive-free','static'), (12,'reactive-free','reactive-aware'),
         (19,'proactive-aware','static'), (15,'proactive-aware','proactive-free')]
AWARE = [(s,f'{p}-free',f'{p}-aware') for s in (14,19) for p in ('reactive','proactive')]


def read(path):
    return json.loads(path.read_text())


def records(path):
    with path.open(newline='') as f:
        return list(csv.DictReader(f))


def samples(path, manifest):
    origin = datetime.fromisoformat(manifest['start_at'])
    for file in sorted((path/'results').glob('*/*/*/samples.csv')):
        shift = (datetime.fromisoformat(read(file.with_name('metadata.json'))['actual_start_utc'])-origin).total_seconds()
        with file.open(newline='') as f:
            for r in csv.DictReader(f):
                yield (file.parent.parent.name, int(r['object_id'])-manifest['object_id_offset'],
                       shift+float(r['scheduled_at_s']), r['status'],
                       float(r['latency_ms']) if r['status']=='OK' and r['latency_ms'] else 30000.)


def quantile(values, q):
    return sorted(values)[max(0, math.ceil(q*len(values))-1)] if values else float('nan')


def formatted(values):
    r = interval(values)
    return f"{r['mean']:.2f} [{r['ci95_low']:.2f}, {r['ci95_high']:.2f}]"


def timelines(selected, moves):
    for s in SCENARIOS:
        scenario = load_scenario(selected[s,'static',1][2]/'source-scenario.yaml')
        for workload in scenario.workloads:
            fig,(top,bottom)=plt.subplots(2,1,sharex=True,figsize=(9.6,5),layout='constrained',gridspec_kw={'height_ratios':[1,2]})
            demand(top,workload,scenario.duration)
            for i,p in enumerate(POLICIES):
                for seed in SEEDS:
                    y=i+(seed-3)*.13
                    for start,end,source,dest in moves[s,p,seed].get((workload.target.kind,workload.target.object_id),[]):
                        bottom.plot([start/60,end/60],[y,y],color=COLORS[dest],lw=2)
                        bottom.scatter([start/60],[y],s=10,facecolors='white',edgecolors=COLORS[dest],zorder=3)
                        bottom.scatter([end/60],[y],s=10,color=COLORS[dest],marker='s',zorder=3)
            bottom.set_yticks(range(7),[LABELS[p] for p in POLICIES],fontsize=9)
            earliest = min([-.4] + [start/60 for p in POLICIES for seed in SEEDS
                for start,_,_,_ in moves[s,p,seed].get((workload.target.kind,workload.target.object_id),[])])
            bottom.set_ylim(6.5,-.5); bottom.set_xlim(earliest-.1,scenario.duration/60+.1)
            bottom.set_xlabel('Minutes from scheduled traffic start. Five rows per policy (seeds 1–5)')
            bottom.axvline(0,color='gray',lw=.7,ls=':'); bottom.grid(axis='x',alpha=.2)
            fig.suptitle(f'{s:02d} · {workload.name} · all five seeds')
            suffix=f'-{workload.target.object_id}' if len(scenario.workloads)>1 else ''
            fig.savefig(FIG/f'{s:02d}{suffix}.pdf'); plt.close(fig)


def payback(bins):
    evidence=[]
    for name,cases in [('break-even.pdf',CASES),('break-even-aware-free.pdf',AWARE)]:
        fig,axes=plt.subplots(2,2,figsize=(10,6.8),layout='constrained')
        for ax,(s,a,b) in zip(axes.flat,cases):
            seconds=sorted(set().union(*(set(bins[s,p,r]) for p in (a,b) for r in SEEDS)))
            curves=[]
            for seed in SEEDS:
                total=0.; curve=[]
                for t in seconds:
                    total+=bins[s,a,seed].get(t,0)-bins[s,b,seed].get(t,0)
                    curve.append(total)
                    evidence.append(dict(scenario=s,first=a,second=b,seed=seed,second_index=t,debt_request_seconds=total))
                curves.append(curve)
                ax.plot(seconds,curve,lw=.6,alpha=.3,color='#2764ad')
            cis=[interval(list(v)) for v in zip(*curves)]
            ax.plot(seconds,[v['mean'] for v in cis],color='#2764ad',lw=1.8)
            ax.fill_between(seconds,[v['ci95_low'] for v in cis],[v['ci95_high'] for v in cis],alpha=.15,color='#2764ad')
            ax.axhline(0,color='gray',lw=.7); ax.grid(alpha=.15)
            ax.set_title(f'{s:02d}: {LABELS[a]} − {LABELS[b]}',fontsize=10)
            ax.set_xlabel('Scheduled arrival time (s)'); ax.set_ylabel('Cumulative debt (request-s)')
        fig.savefig(FIG/name); plt.close(fig)
    write_csv(OUT/'stage3-repeated-payback.csv',evidence)


def write_tables(report, runrows, objects, phases, cutovers):
    (TEX/'tables').mkdir(parents=True,exist_ok=True)
    table=[r'\begin{table}[htbp]\centering\small',
           r'\caption{Policy outcomes over 90 runs per policy. Latency is the median across 18 scenario means, each averaging five seeds. Moves and requests above one second are totals across all runs. The last column is a pooled request fraction. All offers succeeded.}',
           r'\label{tab:stage3-policy-outcomes}',
           r'\begin{tabular}{@{}lrrrr@{}}\toprule',
           r'Policy & Moves & \shortstack{Median of scenario means\\(ms)} & Above 1 s & Fraction (\%)\\\midrule']
    for p in POLICIES:
        r=report['policies'][p]
        table.append(f"{LABELS[p]} & {r['moves']} & {r['median_scenario_mean_ms']:.2f} & {r['above_1s']:,} & {100*r['above_1s']/r['offers']:.3f}"+r'\\')
    table.extend([r'\bottomrule\end{tabular}',r'\end{table}'])
    (TEX/'tables/stage3-policy-summary-table.tex').write_text('\n'.join(table)+'\n')
    table=[r'\begin{table}[htbp]\centering\small',
           r'\caption{Offers scheduled during the first source-logged downtime interval. Entries are median [minimum, maximum] across five seeds.}',
           r'\label{tab:stage3-cutover-offers}',
           r'\begin{tabular}{@{}llrr@{}}\toprule',r'Scenario & Policy & Downtime (s) & Offers\\\midrule']
    for s,p in [(12,'reactive-free'),(12,'proactive-free'),(15,'proactive-free'),(15,'proactive-aware'),(19,'reactive-aware'),(19,'proactive-aware')]:
        rr=[min((v for v in cutovers if v['scenario']==s and v['policy']==p and v['seed']==seed),key=lambda v:v['start_s']) for seed in SEEDS]
        d=[v['end_s']-v['start_s'] for v in rr];o=[v['offers'] for v in rr]
        table.append(f'{s:02d} & {LABELS[p]} & {stats.median(d):.2f} [{min(d):.2f}, {max(d):.2f}] & {stats.median(o):.0f} [{min(o)}, {max(o)}]'+r'\\')
    table.extend([r'\bottomrule\end{tabular}',r'\end{table}'])
    (TEX/'tables/stage3-cutover-table.tex').write_text('\n'.join(table)+'\n')
    a=report['policies']['proactive-aware'];b=report['policies']['static'];total=report['online_durations']['total'];down=report['online_durations']['downtime']
    (TEX/'sections/stage3-duration-findings.tex').write_text(
        f"Across {a['offers']:,} offers per policy, proactive aware had {a['above_1s']:,} requests\n"
        f"above one second ({100*a['above_1s']/a['offers']:.3f}\\%), compared with static's\n"
        f"{b['above_1s']:,} ({100*b['above_1s']/b['offers']:.3f}\\%). All {report['status_counts']['OK']:,} offers across the\n"
        "630 policy executions completed successfully.\n\n"
        f"Across {total['n']} completed online moves, total duration averaged {total['mean']:.2f}~s\n"
        f"(range {total['minimum']:.2f}--{total['maximum']:.2f}~s), and downtime averaged {down['mean']:.2f}~s\n"
        f"(range {down['minimum']:.2f}--{down['maximum']:.2f}~s). The fixed estimates were 7.21 and\n"
        f"2.91~s, respectively. Downtime exceeded its estimate in {down['above_estimate']} of {down['n']} moves.\n")
    table=[r'\begin{table}[htbp]\centering\small',
           r'\caption{Scenario 09 per-object outcomes. Means and pointwise 95\% intervals across five seeds. The p99 is computed within each run before averaging. Each object receives 21,600 offers per run.}',
           r'\label{tab:stage3-objects}',r'\begin{tabular}{@{}lrr@{}}\toprule',r'Policy / object & Mean ms [95\% CI] & p99 ms [95\% CI]\\\midrule']
    for p in ('static','reactive-aware','proactive-aware'):
        for obj in (9,10,11):
            rr=[r for r in objects if r['scenario']==9 and r['policy']==p and r['object']==obj]
            table.append(f'{LABELS[p]} / {obj} & '+formatted([r['mean_ms'] for r in rr])+' & '+formatted([r['p99_ms'] for r in rr])+r'\\')
    table.extend([r'\bottomrule\end{tabular}',r'\end{table}'])
    (TEX/'tables/stage3-object-table.tex').write_text('\n'.join(table)+'\n')
    table=[r'\begin{table}[htbp]\centering\small',
           r'\caption{Selected phase mean latencies per offer, with pointwise 95\% intervals across five seeds. Windows use scheduled arrival times relative to traffic start.}',
           r'\label{tab:stage3-regional-phases}',r'\begin{tabular}{@{}lllr@{}}\toprule',r'Scenario / window (s) & Policy & Ingress & Mean ms [95\% CI]\\\midrule']
    for s,start,end,region,policies in [(3,180,480,'us',('static','reactive-aware','proactive-aware')),(12,120,140,'us',('reactive-free','reactive-aware','proactive-free')),(15,120,170,'all',('proactive-free','proactive-aware')),(15,170,180,'all',('proactive-free','proactive-aware')),(19,120,150,'us',('reactive-aware','proactive-aware'))]:
        for p in policies:
            rr=[r for r in phases if (r['scenario'],r['policy'],r['start'],r['end'],r['region'])==(s,p,start,end,region)]
            table.append(f'{s:02d} / {start}--{end} & {LABELS[p]} & {region.upper()} & '+formatted([r['mean_ms'] for r in rr])+r'\\')
    table.extend([r'\bottomrule\end{tabular}',r'\end{table}'])
    (TEX/'tables/stage3-phase-table.tex').write_text('\n'.join(table)+'\n')


def main():
    selected=policy_cohort()
    summary,differences=summarize(selected)
    write_csv(OUT/'stage3-policy-confidence-intervals.csv',summary)
    write_csv(OUT/'stage3-paired-differences.csv',differences)
    runrows=[]; phases=[]; objects=[]; durations=[]; cutovers=[]; moves={}; bins={}; allstatuses=Counter()
    for (s,p,seed),(m,metrics,path) in sorted(selected.items()):
        rows=list(samples(path,m)); values=[r[4] for r in rows]; ok=[r[4] for r in rows if r[3]=='OK']
        measured=read(path/'request-latency.json')
        assert len(rows)==measured['offered_requests']
        assert math.isclose(stats.mean(values),1000*measured['mean_latency_seconds_per_offered_request'],rel_tol=1e-10)
        allstatuses.update(r[3] for r in rows)
        move=intervals(path); moves[s,p,seed]=move
        runrows.append(dict(scenario=s,policy=p,seed=seed,offers=len(rows),failed=len(rows)-len(ok),
                            mean_ms=stats.mean(values),p95_ms=quantile(ok,.95),p99_ms=quantile(ok,.99),
                            above_1s=sum(v>1000 for v in values),moves=sum(map(len,move.values()))))
        bins[s,p,seed]=defaultdict(float)
        if s in {case[0] for case in CASES+AWARE}:
            for r in rows: bins[s,p,seed][math.floor(r[2])]+=r[4]/1000
        for obj in sorted({r[1] for r in rows}):
            v=[r[4] for r in rows if r[1]==obj]; success=[r[4] for r in rows if r[1]==obj and r[3]=='OK']
            objects.append(dict(scenario=s,policy=p,seed=seed,object=obj,offers=len(v),mean_ms=stats.mean(v),p99_ms=quantile(success,.99)))
        for start,end in zip(PHASES.get(s,()),PHASES.get(s,())[1:]):
            for region in ('all','eu','us','ap'):
                v=[r[4] for r in rows if start<=r[2]<end and (region=='all' or r[0]==region)]
                if v:phases.append(dict(scenario=s,policy=p,seed=seed,start=start,end=end,region=region,offers=len(v),mean_ms=stats.mean(v)))
        for stage in records(path/'relocation-stages.csv'):
            if stage['stage'] not in ('total','downtime') or stage['outcome']!='ok':continue
            duration=float(stage['duration_ms'])/1000
            durations.append(dict(scenario=s,policy=p,seed=seed,stage=stage['stage'],duration_s=duration))
            if stage['stage']=='downtime':
                end=(datetime.fromisoformat(stage['time'])-datetime.fromisoformat(m['start_at'])).total_seconds();start=end-duration
                obj=int(stage['object_id'])-m['object_id_offset']
                cutovers.append(dict(scenario=s,policy=p,seed=seed,object=obj,start_s=start,end_s=end,
                                     offers=sum(start<=r[2]<end and r[1]==obj for r in rows)))
        if len(runrows)%70==0:print(f'Processed {len(runrows)}/630 runs',flush=True)
    for name,rows in [('runs',runrows),('phases',phases),('objects',objects),('durations',durations),('cutovers',cutovers)]:
        write_csv(OUT/f'stage3-repeated-{name}.csv',rows)
    report={'executions':630,'status_counts':dict(allstatuses),
            'oracle_setup_policy':'relocate_after_configuration',
            'observations':[{'collection':str(d.directory.relative_to(ROOT)), 'id':d.observation['id']} for _,_,d in selected.values()],
            'policies':{},'paired_comparisons':{}}
    for p in POLICIES:
        rr=[r for r in runrows if r['policy']==p]
        report['policies'][p]=dict(offers=sum(r['offers'] for r in rr),failed=sum(r['failed'] for r in rr),
            above_1s=sum(r['above_1s'] for r in rr),moves=sum(r['moves'] for r in rr),
            median_scenario_mean_ms=stats.median(stats.mean(r['mean_ms'] for r in rr if r['scenario']==s) for s in SCENARIOS))
    for a,b in [('reactive-free','reactive-aware'),('proactive-free','proactive-aware'),('static','proactive-aware'),('reactive-aware','proactive-aware'),('proactive-aware','oracle'),('reactive-aware','oracle')]:
        dd=[r for r in differences if r['first']==a and r['second']==b and r['metric']=='mean_latency_ms_per_offered_request']
        report['paired_comparisons'][a+' minus '+b]={k:[r['scenario'] for r in dd if f(r)] for k,f in
            [('second_lower_mean',lambda r:r['mean']>0),('second_lower_ci',lambda r:r['ci95_low']>0),
             ('second_higher_ci',lambda r:r['ci95_high']<0),('includes_zero',lambda r:r['ci95_low']<=0<=r['ci95_high'])]}
    online=[r for r in durations if r['policy'] in POLICIES[2:6]]
    report['online_durations']={stage:dict(n=len(v),mean=stats.mean(v),minimum=min(v),maximum=max(v),above_estimate=sum(x>estimate for x in v))
        for stage,estimate in [('total',7.206946191648148),('downtime',2.912493664388889)]
        for v in [[r['duration_s'] for r in online if r['stage']==stage]]}
    (OUT/'stage3-repeated-evidence.json').write_text(json.dumps(report,indent=2)+'\n')
    table=[r'\begin{longtable}{@{}llr@{}}',r'\caption{Mean latency per offered request (ms), mean and pointwise 95\% confidence interval across five seeds.}\label{tab:stage3-all-ci}\\',r'\toprule Scenario & Policy & Mean [95\% CI]\\\midrule\endfirsthead',r'\toprule Scenario & Policy & Mean [95\% CI]\\\midrule\endhead']
    for s in SCENARIOS:
        for p in POLICIES:
            table.append(f'{s:02d} & {LABELS[p]} & '+formatted([selected[s,p,r][1]['mean_latency_ms_per_offered_request'] for r in SEEDS])+r'\\')
        table.append(r'\midrule')
    table.extend([r'\bottomrule',r'\end{longtable}'])
    (TEX/'tables').mkdir(parents=True,exist_ok=True)
    (TEX/'tables/stage3-confidence-table.tex').write_text('\n'.join(table)+'\n')
    write_tables(report,runrows,objects,phases,cutovers)
    timelines(selected,moves);payback(bins)
    print(json.dumps({k:v for k,v in report.items() if k!='observations'},indent=2))

if __name__=='__main__':main()
