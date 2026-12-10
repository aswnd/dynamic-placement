#!/usr/bin/env python3
import argparse
import json
from pathlib import Path


def plot(summary, output):
    import matplotlib.pyplot as plt
    trials=json.loads(summary.read_text())['trials']
    fig,ax=plt.subplots(figsize=(9,5))
    for y,t in enumerate(trials):
        ready=t['replacement_ready_after_pause_s']
        client=t['first_replacement_client_after_pause_s']
        ax.plot([ready,client],[y,y],color='#c4c9ce',lw=3,zorder=1)
    series=[('Replacement ready','replacement_ready_after_pause_s','o','#3263a8'),
            ('Locust success','first_replacement_client_after_pause_s','s','#d77823'),
            ('Source unpause','actual_pause_command_interval_s','x','#595959')]
    for label,key,marker,color in series:
        ax.scatter([t[key] for t in trials],range(len(trials)),label=label,marker=marker,color=color,s=44,zorder=3)
    ax.scatter([t['native_probes']['gateway']['first_success_after_pause_s'] for t in trials],range(len(trials)),label='Native client via gateway',marker='|',color='#15824a',s=180,zorder=4)
    ax.set_yticks(range(len(trials)),[t['trial'] for t in trials]);ax.invert_yaxis()
    ax.set_xlim(0,65);ax.set_xlabel('Seconds after pause command began')
    ax.set_title('Recovery serving resumes before Locust records successful completion')
    ax.grid(axis='x',alpha=.2);ax.spines[['top','right']].set_visible(False)
    ax.legend(loc='upper center',bbox_to_anchor=(.5,-.14),ncol=2,frameon=False)
    fig.tight_layout();output.mkdir(parents=True,exist_ok=True)
    fig.savefig(output/'recovery-boundaries.pdf',bbox_inches='tight')
    plt.close(fig)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--summary',type=Path,default=Path('results/stage1/recovery-pause/analysis/summary.json'))
    parser.add_argument('--output',type=Path,default=Path('latex/figures/stage1'))
    args=parser.parse_args();plot(args.summary,args.output)
