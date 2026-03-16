#!/usr/bin/env python3
"""
Script to collect CacheKit metrics from Flink REST API.
Based on学长's approach.
"""

import json
import urllib.request
import urllib.parse
import sys
import time

def get_json(url):
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.load(resp)

def collect_cachekit_metrics():
    base = "http://localhost:8081"
    
    try:
        jobs_payload = get_json(f"{base}/jobs/overview")
    except Exception as e:
        print(f"Error fetching jobs: {e}")
        return
    
    jobs = jobs_payload.get("jobs", [])
    print(f"Found {len(jobs)} jobs")
    
    for job in jobs:
        jid = job.get("jid")
        state = job.get("state")
        end_time = job.get("end-time", 0)
        print(f"\nJob: {jid[:20]}... State: {state}, End time: {end_time}")
        
        if state != "RUNNING" and end_time > 0:
            print("  Job already finished, skipping...")
            continue
            
        try:
            job_detail = get_json(f"{base}/jobs/{jid}")
        except Exception as e:
            print(f"  Error getting job detail: {e}")
            continue
        
        vertices = job_detail.get("vertices", [])
        print(f"  Found {len(vertices)} vertices")
        
        for vertex in vertices:
            vid = vertex.get("id")
            name = vertex.get("name")
            
            try:
                metrics = get_json(f"{base}/jobs/{jid}/vertices/{vid}/metrics")
            except Exception as e:
                print(f"    Error getting metrics for {name}: {e}")
                continue
            
            # Find cachekit metrics
            cachekit_metrics = [m for m in metrics if m.get("id") and "cachekit" in m.get("id", "").lower()]
            
            if cachekit_metrics:
                print(f"\n    === {name} ===")
                print(f"    CacheKit metrics count: {len(cachekit_metrics)}")
                
                # Get metric values
                metric_ids = [m.get("id") for m in cachekit_metrics]
                for idx in range(0, len(metric_ids), 50):
                    chunk = metric_ids[idx:idx + 50]
                    params = urllib.parse.urlencode({"get": ",".join(chunk)})
                    try:
                        values = get_json(f"{base}/jobs/{jid}/vertices/{vid}/metrics?{params}")
                    except Exception as e:
                        continue
                    
                    for item in values:
                        metric_id = item.get("id")
                        value = item.get("value")
                        if metric_id:
                            print(f"      {metric_id}: {value}")
            else:
                print(f"    {name}: No CacheKit metrics")

if __name__ == "__main__":
    print("=== CacheKit Metrics Collector ===")
    collect_cachekit_metrics()
