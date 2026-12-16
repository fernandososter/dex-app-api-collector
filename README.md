# COMMAND TO START 

## REPLACE <> AND LOGS OUTPUT FOLDERS WITH CORRECT NAMES: 
 nohup python3 dex-app-api-collector.py  --namespace "<NAMESPACE>"   --deployment "dex-app-<NAME>-api"   --since 10m   --sleep 600   --retry-delay 15   --retention-days 7   --output /tmp/logs/dex-app-api.log > /tmp/logs/capture-console.log 2>&1 < /dev/null &