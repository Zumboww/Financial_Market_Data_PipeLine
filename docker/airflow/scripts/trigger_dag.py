import requests, json

BASE = 'http://localhost:8086/api/v2'
token = 'eyJhbGciOiJIUzUxMiIsImtpZCI6Im5vdC11c2VkIiwidHlwIjoiSldUIn0.eyJzdWIiOiJBbm9ueW1vdXMiLCJyb2xlIjoiQURNSU4iLCJ0ZWFtcyI6W10sImp0aSI6ImM4ZDE0OTU2ZDE4MjQyNmQ4ZDk2NWJlYTdkNWIxNGY5IiwiYXVkIjoiYXBhY2hlLWFpcmZsb3ciLCJuYmYiOjE3ODA1MTU4NTYsImV4cCI6MTc4MDYwMjI1NiwiaWF0IjoxNzgwNTE1ODU2fQ.7LCjXZJFPnjb2smqvzbQ2jU2wtnYenCF9ll2XOdkJLa5WwdleqDwVHicP0g7-YpY_Amv8KDzUylhklO2USCF8A'
headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}

# Delete old DAG run
old_run_id = 'manual__2026-06-03T19:36:16.927743+00:00'
print(f'Deleting old DAG run: {old_run_id}')
r = requests.delete(f'{BASE}/dags/start_pipeline/dagRuns/{old_run_id}', headers=headers)
print(f'  DELETE status: {r.status_code}, response: {r.text[:100]}')

# Trigger new DAG run
body = {'logical_date': '2026-06-03T19:46:00Z'}
r = requests.post(f'{BASE}/dags/start_pipeline/dagRuns', headers=headers, json=body)
print(f'Trigger status: {r.status_code}')
data = r.json()
print(f'  run_id: {data.get("dag_run_id")}')
print(f'  state: {data.get("state")}')
