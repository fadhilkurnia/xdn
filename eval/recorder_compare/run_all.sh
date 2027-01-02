#!/bin/bash
# Runs on the driver node (10.10.1.5), alone: run_all.sh <unix time at which to stop>. Log: ~/run_all.log
# Needs: ~/kit with these scripts, and ssh from here to 10.10.1.1-5 without a prompt.
set -x
STOP=$1; cd ~/kit
pids=()
for i in 1 2 3 4 5; do h=10.10.1.$i
  ssh -o StrictHostKeyChecking=accept-new $h true && scp -q node_setup.sh $h:node_setup.sh
  ssh $h 'bash node_setup.sh > node_setup.log 2>&1; tail -4 node_setup.log' > ~/setup-$i.txt 2>&1 & pids+=($!)
done
wait "${pids[@]}"; tail -n 5 ~/setup-*.txt
[ "$(cat ~/setup-*.txt | grep -cx NODE_READY)" = 5 ] || { echo "RUN_ALL_FAILED setup"; exit 1; }
bash build.sh > ~/build.log 2>&1; tail -15 ~/build.log
grep -q "^BUILD_DONE" ~/build.log || { echo "RUN_ALL_FAILED build"; exit 1; }
python3 compare.py --rounds 1 --rates 300 --secs 10 > ~/smoke.log 2>&1
mkdir -p /local/smoke; mv /local/results/* /local/smoke/
OK=$(python3 - <<'P'
import json
print(",".join(r["v"] for r in map(json.loads, open("/local/smoke/results.jsonl")) if "error" not in r and r.get("same", True)))
P
)
echo "SMOKE_PASSED: $OK"
case ",$OK," in *,bpflog,*) ;; *) echo "RUN_ALL_FAILED smoke"; exit 1;; esac
case ",$OK," in *,fuselog,*) ;; *) echo "RUN_ALL_FAILED smoke"; exit 1;; esac
python3 compare.py --rounds 3 --secs 30 --stop-at "$STOP" --only "$OK" > ~/long.log 2>&1
tail -3 ~/long.log; echo RUN_ALL_DONE
