from pathlib import Path
from collections import defaultdict
import csv
import json
import math
import statistics

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from experiments.analysis.stage3_repeated import interval, write_csv
from experiments.analysis.evidence import policy_cohort, forecast_cohort
from experiments.analysis.forecast_repeated import summarize, SCENARIOS, POLICIES, ERRORS, SEEDS
from experiments.stage4.analyze_containernet import forecast_errors

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'results/stage3/forecast'
TEX = ROOT / 'latex'
METRIC = 'mean_latency_ms_per_offered_request'
NAMES = {3:'Abrupt shift',4:'Gradual shift',12:'Short burst',15:'Lull before peak',17:'Three-cluster journey'}


def records(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def sequence(directory):
    rows = [r for r in records(directory/'policy-relocations.csv') if r['status']=='complete']
    return tuple((r['current_cluster_id'],r['candidate_cluster_id']) for r in sorted(rows,key=lambda r:r['action_time']))


def cell(row):
    return f"{row['mean']:.2f} [{row['ci95_low']:.2f}, {row['ci95_high']:.2f}]"


def verify_measurements(directory):
    values = []
    for path in (directory/'results').glob('*/*/*/samples.csv'):
        with path.open() as handle:
            for row in csv.DictReader(handle):
                values.append(float(row['latency_ms']) if row['status']=='OK' and row['latency_ms'] else 30000.)
    recorded = json.loads((directory/'request-latency.json').read_text())
    if len(values) != recorded['offered_requests'] or not values:
        raise ValueError(f'offer count mismatch: {directory}')
    if not math.isclose(math.fsum(values)/len(values), recorded['mean_latency_seconds_per_offered_request']*1000, rel_tol=1e-10, abs_tol=1e-8):
        raise ValueError(f'latency mean mismatch: {directory}')
    for threshold, field in ((250,'above_250ms'),(1000,'above_1s')):
        if sum(value>threshold for value in values) != recorded[field]:
            raise ValueError(f'threshold count mismatch: {directory}')


def plot_forecast_error(rows):
    groups = [
        ("Amplitude error ($b=0$)", [(v, 0.) for v in (.2, .4, .8)]),
        ("Phase error ($q_a=0$)", [(0., v) for v in (.2, .4, .8)]),
        ("Combined ($q_a=b$)", [(v, v) for v in (.2, .4)]),
    ]
    metrics = [("mae", "Rate MAE (requests/s)"),
               ("rmse", "Rate RMSE (requests/s)"),
               ("phase_mae", "Mean absolute offset (s)")]
    colors = {0.2: "#2764ad", 0.4: "#c74b37", 0.8: "#308458"}
    markers = {0.2: "o", 0.4: "s", 0.8: "^"}
    figure, axes = plt.subplots(3, 3, figsize=(7.2, 6.7),
                                sharex=True, sharey="row", layout="constrained")
    for column, (title, conditions) in enumerate(groups):
        for row, (metric, label) in enumerate(metrics):
            axis = axes[row, column]
            for amplitude, phase in conditions:
                values = sorted((r for r in rows
                                 if (float(r["amplitude"]), float(r["phase"]))
                                 == (amplitude, phase)), key=lambda r: float(r["lead_s"]))
                magnitude = max(amplitude, phase)
                axis.plot([float(r["lead_s"]) for r in values],
                          [float(r[metric]) for r in values],
                          color=colors[magnitude], marker=markers[magnitude],
                          markersize=3, linewidth=1.2, label=f"{magnitude:g}")
            axis.set_xlim(0, 110)
            axis.set_xticks([0, 30, 60, 90, 110])
            axis.grid(alpha=.18)
            axis.tick_params(labelsize=8, length=2)
            if row == 0:
                axis.set_title(title, fontsize=9)
            if column == 0:
                axis.set_ylabel(label, fontsize=9)
            if row == 2:
                axis.set_xlabel("Forecast lead (s)", fontsize=9)
    for row, (metric, _) in enumerate(metrics):
        maximum = max(float(r[metric]) for r in rows)
        axes[row, 0].set_ylim(0, maximum * 1.08 if maximum else 1)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    figure.legend(handles, labels, title="Configured error magnitude",
                  loc="outside lower center", ncol=3, frameon=False,
                  fontsize=9, title_fontsize=9)
    figure.savefig(TEX / "figures/stage3/forecast-error.pdf")
    plt.close(figure)


def main():
    refs = policy_cohort()
    selected = forecast_cohort(refs)
    summaries, differences = summarize(selected, refs)
    write_csv(OUT/'stage3-forecast-outcomes.csv', summaries)
    write_csv(OUT/'stage3-forecast-paired-differences.csv', differences)
    summary = {(r['scenario'],r['policy'],r['amplitude_noise'],r['phase_noise']):r for r in summaries if r['metric']==METRIC}
    paired = {(r['scenario'],r['policy'],r['amplitude_noise'],r['phase_noise'],r['reference']):r for r in differences if r['metric']==METRIC}
    leads, runs = [], []
    for key,(m,_,d) in sorted(selected.items()):
        verify_measurements(d)
        s,p,a,b,seed=key
        base=refs[s,p,seed][2]
        seq=sequence(d)
        perf=json.loads((d/'performance.json').read_text())['whole_run_outcomes']
        run=dict(scenario=s,policy=p,amplitude=a,phase=b,seed=seed,run_id=m['run_id'],
                 sequence_matches=seq==sequence(base),moves=len(seq),sequence=str(seq),
                 offers=perf['requests'],successful=perf['successful'])
        runs.append(run)
        config=dict(amplitude_noise=a,phase_noise=b,error_seed=seed)
        leads.extend(dict(scenario=s,policy=p,amplitude=a,phase=b,seed=seed,**lead)
                     for lead in forecast_errors(d,{**m,'forecast':config}))
    write_csv(OUT/'stage3-forecast-runs.csv', runs)
    write_csv(OUT/'stage3-forecast-leads.csv', leads)
    grouped=defaultdict(list)
    for r in leads:grouped[r['amplitude'],r['phase'],r['lead_s']].append(r)
    pooled=[]
    for (a,b,lead),rows in sorted(grouped.items()):
        n=sum(r['forecast_samples'] for r in rows)
        pooled.append(dict(amplitude=a,phase=b,lead_s=lead,samples=n,
            mae=sum(r['rate_mae_rps']*r['forecast_samples'] for r in rows)/n,
            rmse=math.sqrt(sum(r['rate_rmse_rps']**2*r['forecast_samples'] for r in rows)/n),
            phase_mae=sum(r['phase_offset_mae_s']*r['forecast_samples'] for r in rows)/n))
    write_csv(OUT/'stage3-forecast-pooled-leads.csv',pooled)
    plot_forecast_error(pooled)
    lines=[r'\small',r'\begin{longtable}{@{}llrr@{}}',
           r'\caption{Five-seed forecast outcomes. Mean latency and noisy-minus-perfect differences are in ms per offered request. Brackets are pointwise 95\% confidence intervals. Match counts compare destination sequences with the same-seed perfect reference.}\label{tab:stage3-forecast-all}\\',
           r'\toprule $(q_a,b)$ & Policy & Mean [95\% CI] & Difference [95\% CI]\\\midrule\endfirsthead',
           r'\toprule $(q_a,b)$ & Policy & Mean [95\% CI] & Difference [95\% CI]\\\midrule\endhead',
           r'\bottomrule\endfoot']
    for s in SCENARIOS:
        matches=sum(r['sequence_matches'] for r in runs if r['scenario']==s)
        lines.append(r'\multicolumn{4}{l}{\textbf{'+f'{s:02d}: {NAMES[s]}'+'}'+f', matching sequences: {matches}/80'+r'}\\')
        for a,b in ERRORS:
            for p in POLICIES:
                lines.append(f'({a:g}, {b:g}) & '+p.split('-')[1].capitalize()+' & '+cell(summary[s,p,a,b])+' & '+cell(paired[s,p,a,b,p])+r'\\')
        lines.append(r'\midrule')
    lines.append(r'\end{longtable}\normalsize')
    (TEX/'tables').mkdir(parents=True,exist_ok=True)
    (TEX/'tables/forecast-outcomes-table.tex').write_text('\n'.join(lines)+'\n')
    crossings=[]
    for s in SCENARIOS:
        for p in POLICIES:
            for kind in ('Amplitude','Phase'):
                row=dict(scenario=s,policy=p,sweep=kind)
                for ref in (p,'static','reactive-free','reactive-aware'):
                    tested=[(v,paired[s,p,v if kind=='Amplitude' else 0.,v if kind=='Phase' else 0.,ref]) for v in (.2,.4,.8)]
                    hits=[(v,r) for v,r in tested if r['ci95_low']>0]
                    row[ref]=f'{hits[0][0]:g}' if hits else '--'
                crossings.append(row)
    # Uniform columns because each policy uses a differently named perfect reference.
    cross=[dict(scenario=r['scenario'],policy=r['policy'],sweep=r['sweep'],perfect=r[r['policy']],static=r['static'],reactive_free=r['reactive-free'],reactive_aware=r['reactive-aware']) for r in crossings]
    write_csv(OUT/'stage3-forecast-crossovers.csv',cross)
    lines=[r'\begin{tabular}{@{}lllrrrr@{}}\toprule',r'Scenario & Policy & Sweep & Perfect & Static & Reactive free & Reactive aware\\\midrule']
    for r in cross:lines.append(f"{r['scenario']:02d} & {r['policy'].split('-')[1].capitalize()} & {r['sweep']} & "+' & '.join(r[k] for k in ('perfect','static','reactive_free','reactive_aware'))+r'\\')
    lines.append(r'\bottomrule\end{tabular}')
    (TEX/'tables/forecast-crossovers-table.tex').write_text('\n'.join(lines)+'\n')
    for p in POLICIES:
        fig,axes=plt.subplots(5,3,figsize=(10,11),layout='constrained')
        for i,s in enumerate(SCENARIOS):
            for j,(title,settings) in enumerate([('Amplitude',[(v,0.) for v in (0.,.2,.4,.8)]),('Phase',[(0.,v) for v in (0.,.2,.4,.8)]),('Combined',[(v,v) for v in (0.,.2,.4)])]):
                ax=axes[i,j]; stats=[]
                for a,b in settings:
                    stats.append(interval([refs[s,p,r][1][METRIC] for r in SEEDS]) if a==b==0 else summary[s,p,a,b])
                x=[max(a,b) for a,b in settings]
                ax.errorbar(x,[r['mean'] for r in stats],yerr=[[r['mean']-r['ci95_low'] for r in stats],[r['ci95_high']-r['mean'] for r in stats]],fmt='o-',color='#22689a',capsize=3,label='Proactive (95% CI)')
                for ref,color,style in [('static','#555555',':'),('reactive-free','#ba5b2d','--'),('reactive-aware','#288159','-.')]:
                    avg=statistics.mean(refs[s,ref,r][1][METRIC] for r in SEEDS)
                    ax.axhline(avg,color=color,ls=style,lw=1,label=ref.replace('-',' ').capitalize())
                ax.set_title(f'{s:02d} {NAMES[s]} · {title}',fontsize=9)
                ax.set_xticks(x);ax.grid(alpha=.15);ax.set_ylim(bottom=0)
                if j==0:ax.set_ylabel('Mean latency (ms)')
                if i==4:ax.set_xlabel('Configured error parameter')
        handles,labels=axes[0,0].get_legend_handles_labels()
        fig.legend(handles,labels,loc='outside lower center',ncol=4,fontsize=8)
        fig.savefig(TEX/f'figures/stage3/forecast-{p}.pdf');plt.close(fig)
    evidence=dict(executions=len(runs),offers=sum(r['offers'] for r in runs),successful=sum(r['successful'] for r in runs),
                  sequence_matches=sum(r['sequence_matches'] for r in runs),
                  changed_sequences=[r for r in runs if not r['sequence_matches']],
                  reference_differences={ref:dict(worse=sum(r['ci95_low']>0 for r in differences if r['metric']==METRIC and (r['reference']==r['policy'] if ref=='perfect' else r['reference']==ref)),better=sum(r['ci95_high']<0 for r in differences if r['metric']==METRIC and (r['reference']==r['policy'] if ref=='perfect' else r['reference']==ref))) for ref in ('perfect','static','reactive-free','reactive-aware')})
    (OUT/'forecast-repeated-evidence.json').write_text(json.dumps(evidence,indent=2)+'\n')
    print(json.dumps(evidence,indent=2))


if __name__=='__main__':main()
