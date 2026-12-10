#!/usr/bin/env python3
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def table(path, caption, label, columns, header, rows, size='small'):
    text = [r'\begin{table}[htbp]', '  \\centering\\'+size,
            '  \\caption{'+caption+'}', '  \\label{'+label+'}',
            '  \\begin{tabular}{@{}'+columns+'@{}}', r'    \toprule',
            '    '+header+r'\\', r'    \midrule']
    text += ['    '+' & '.join(row)+r'\\' for row in rows]
    text += [r'    \bottomrule', r'  \end{tabular}', r'\end{table}', '']
    path.write_text('\n'.join(text))


def main():
    analysis=ROOT/'results/stage1/recovery-pause/analysis'
    s=json.loads((analysis/'summary.json').read_text())
    assert s['status']=='analyzed' and len(s['trials'])==9
    tables=ROOT/'latex/tables'
    tables.mkdir(parents=True,exist_ok=True)
    fields=[('Pause--ready','ready_s'),('Pause--native gateway success','native_gateway_success_s'),
            ('Pause--native direct success','native_direct_success_s'),('Pause--Locust success','locust_success_s')]
    groups=s['group_medians']
    assert [r['pause_seconds'] for r in groups]==[30,45,60]
    table(tables/'recovery-summary-table.tex',
          r'Recovery endpoint medians in seconds from pause-command start, three 1~MiB trials per pause duration. Success refers to a response joined to replacement execution.',
          'tab:s1-recovery-summary','lrrr',r'Endpoint & 30~s pause & 45~s pause & 60~s pause',
          [[label]+[f'{r[key]:.3f}' for r in groups] for label,key in fields])
    rows=[];outcomes=[];csvrows=[]
    for t in sorted(s['trials'],key=lambda t:int(t['trial'].rsplit('-',1)[1])):
        audit=t['invariant_audit'];assert not audit['violations'] and not audit['inconclusive']
        n=int(t['trial'].rsplit('-',1)[1]);p=t['native_probes']
        values=[t['actual_pause_command_interval_s'],t['replacement_ready_after_pause_s'],
                p['gateway']['first_success_after_pause_s'],p['node']['first_success_after_pause_s'],t['first_replacement_client_after_pause_s']]
        rows.append([f'{n:02d}',str(t['pause_seconds'])]+[f'{v:.3f}' for v in values])
        status=t['statuses'];outcomes.append([f'{n:02d}',str(t['pause_seconds']),str(status.get('OK',0)),str(status.get('DEADLINE_EXCEEDED',0)),str(status.get('UNKNOWN',0))])
        csvrows.append(dict(trial=t['trial'],pause_seconds=t['pause_seconds'],unpause_s=values[0],ready_s=values[1],native_gateway_s=values[2],native_direct_s=values[3],locust_s=values[4],ok=status.get('OK',0),deadline_exceeded=status.get('DEADLINE_EXCEEDED',0),unknown=status.get('UNKNOWN',0),invariant='PASS'))
    table(tables/'recovery-trials-table.tex',
          r'All recovery observations in seconds from pause-command start. Pause is the requested duration. Unpause is its recorded command start. All objects have 1~MiB initial state.',
          'tab:s1-recovery-observations','rrrrrrr','Trial & Pause & Unpause & Ready & Gateway & Direct & Locust',rows)
    totals=[sum(r[k] for r in csvrows) for k in ('ok','deadline_exceeded','unknown')]
    outcomes.append(['Total','---']+[f'{n:,}'.replace(',','{,}') for n in totals])
    table(tables/'recovery-outcomes-table.tex',
          r'Locust outcomes: 1{,}100 offers per trial, with no generator drops. Native probe requests are additional traffic and are excluded from these counts.',
          'tab:s1-recovery-outcomes','rrrrr',r'Trial & Pause (s) & OK & Deadline exceeded & Unknown',outcomes)
    with (ROOT/'results/stage1/recovery-pause/stage1-recovery-trials.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(csvrows[0]));w.writeheader();w.writerows(csvrows)
    print('Exported nine recovery trials, three tables, and one CSV.')


if __name__=='__main__':main()
