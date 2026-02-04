#!/usr/bin/env python3
"""
Script to start a 3-node cluster for testing.
Starts nodes on ports 65500, 65501, 65502.
"""

import subprocess
import sys
import time
import os
import signal
import argparse

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def start_cluster(mode='primary_secondary', db_dir=None):
    """Start a 3-node cluster."""
    if db_dir is None:
        db_dir = os.path.join(SCRIPT_DIR, 'cluster_data')
    
    os.makedirs(db_dir, exist_ok=True)
    
    # Node configurations
    nodes = [
        ('node1', '127.0.0.1', 65500),
        ('node2', '127.0.0.1', 65501),
        ('node3', '127.0.0.1', 65502),
    ]
    
    # Build peers string (each node knows about all nodes)
    peers_parts = [f"{n[0]}:{n[1]}:{n[2]}" for n in nodes]
    
    processes = []
    
    for node_id, host, port in nodes:
        # Build peers string excluding self
        other_peers = [p for p in peers_parts if not p.startswith(f"{node_id}:")]
        peers_str = ','.join(other_peers)
        
        cmd = [
            sys.executable,
            os.path.join(SCRIPT_DIR, 'cluster_server.py'),
            '--node-id', node_id,
            '--host', host,
            '--port', str(port),
            '--peers', peers_str,
            '--mode', mode,
            '--db-dir', db_dir
        ]
        
        print(f"Starting {node_id} on {host}:{port}...")
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True
        )
        processes.append((node_id, proc))
        time.sleep(0.5)  # Stagger startup
    
    return processes


def stop_cluster(processes):
    """Stop all cluster nodes."""
    for node_id, proc in processes:
        print(f"Stopping {node_id}...")
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def monitor_cluster(processes):
    """Monitor cluster output."""
    import select
    import sys
    
    # Make stdout pipes non-blocking on Unix
    if sys.platform != 'win32':
        import fcntl
        for _, proc in processes:
            fd = proc.stdout.fileno()
            fl = fcntl.fcntl(fd, fcntl.F_GETFL)
            fcntl.fcntl(fd, fcntl.F_SETFL, fl | os.O_NONBLOCK)
    
    try:
        while True:
            for node_id, proc in processes:
                if proc.poll() is not None:
                    print(f"{node_id} has exited with code {proc.returncode}")
                    continue
                
                try:
                    line = proc.stdout.readline()
                    if line:
                        print(f"[{node_id}] {line.strip()}")
                except:
                    pass
            
            time.sleep(0.1)
            
    except KeyboardInterrupt:
        print("\nShutting down cluster...")


def main():
    parser = argparse.ArgumentParser(description='Start a 3-node KV Store cluster')
    parser.add_argument(
        '--mode',
        choices=['primary_secondary', 'masterless'],
        default='primary_secondary',
        help='Replication mode'
    )
    parser.add_argument(
        '--db-dir',
        default=None,
        help='Directory for database files'
    )
    parser.add_argument(
        '--no-monitor',
        action='store_true',
        help='Do not monitor output (run in background)'
    )
    
    args = parser.parse_args()
    
    print(f"Starting 3-node cluster in {args.mode} mode...")
    processes = start_cluster(args.mode, args.db_dir)
    
    print("\nCluster started. Nodes:")
    print("  - node1: 127.0.0.1:65500")
    print("  - node2: 127.0.0.1:65501")
    print("  - node3: 127.0.0.1:65502")
    print("\nPress Ctrl+C to stop the cluster.")
    
    # Set up signal handler
    def signal_handler(sig, frame):
        stop_cluster(processes)
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    if args.no_monitor:
        # Just wait
        try:
            while True:
                time.sleep(1)
                # Check if any process died
                for node_id, proc in processes:
                    if proc.poll() is not None:
                        print(f"{node_id} died unexpectedly")
        except KeyboardInterrupt:
            pass
    else:
        monitor_cluster(processes)
    
    stop_cluster(processes)


if __name__ == '__main__':
    main()
