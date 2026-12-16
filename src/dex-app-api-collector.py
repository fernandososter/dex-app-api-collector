#!/usr/bin/env python3
"""Capture Deployment logs directly to gzip with rotation, retention and retry.
Python 3.8+. Standard library only. Capture one selected replica per connection.
New capture and diagnostic files are compressed while being written. Close a file
before validating it with gzip -t: an active gzip stream has no final trailer yet.
"""
import argparse
from datetime import datetime
import gzip
import math
from pathlib import Path
import queue
import re
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback

STAMP = re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$')
CLEANUP_INTERVAL = 60


def positive(value):
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError('Enter a finite number greater than zero.')
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError('Enter a finite number greater than zero.')
    return number


def positive_integer(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError('Enter an integer greater than zero.')
    if number <= 0:
        raise argparse.ArgumentTypeError('Enter an integer greater than zero.')
    return number


def gzip_level(value):
    number = positive_integer(value)
    if number > 9:
        raise argparse.ArgumentTypeError('Enter a gzip level from 1 to 9.')
    return number


def console(message):
    stamp = datetime.now().astimezone().isoformat(timespec='seconds')
    try:
        print('{} {}'.format(stamp, message), file=sys.stderr, flush=True)
    except OSError:
        pass


def normalized_base(path):
    """Treat output.log and output.log.gz as the same base output path."""
    path = Path(path)
    return path.with_suffix('') if path.suffix == '.gz' else path


class RetainedLogs:
    """Write directly to gzip. Rotate while idle; expire only matching archives."""

    def __init__(self, path, retention_days, rotation_seconds, compression_level=6):
        self.path = normalized_base(path)
        self.retention_seconds = retention_days * 86400
        self.rotation_seconds = rotation_seconds
        self.compression_level = compression_level
        self.stream = None
        self.active_path = None
        self.next_maintenance = 0.0
        self.next_rotation = 0.0
        self.prefix = self.path.stem
        self.suffix = self.path.suffix
        # Keep retention compatibility with uncompressed files from older versions.
        self.archive_pattern = re.compile(
            re.escape(self.prefix) +
            r'_\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}-\d{6}[+-]\d{4}' +
            re.escape(self.suffix) + r'(?:\.gz)?$')
        self.legacy_pattern = re.compile(
            re.escape(self.path.name) + r'\.\d{4}-\d{2}-\d{2}(?:\.gz)?$')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.cleanup()
            self.next_maintenance = time.monotonic() + CLEANUP_INTERVAL
            self.rotate()
        except BaseException:
            self.close()
            raise

    def rotate(self):
        for _ in range(100):
            stamp = datetime.now().astimezone().strftime('%Y-%m-%d_%H-%M-%S-%f%z')
            candidate = self.path.with_name(
                self.prefix + '_' + stamp + self.suffix + '.gz')
            try:
                stream = gzip.open(candidate, 'xt', encoding='utf-8',
                                   compresslevel=self.compression_level)
                # Flush headers immediately. Every write below also sync-flushes.
                stream.flush()
                break
            except FileExistsError:
                continue
            except BaseException:
                if 'stream' in locals():
                    try:
                        stream.close()
                    except OSError:
                        pass
                raise
        else:
            raise OSError('Could not create a unique timestamped gzip file.')
        previous = self.stream
        self.stream = stream
        self.active_path = candidate
        self.next_rotation = time.monotonic() + self.rotation_seconds
        if previous is not None:
            # Write the gzip trailer so the previous file is a complete archive.
            previous.close()
        console('Writing compressed logs to: ' + str(candidate))

    def cleanup(self, now=None):
        cutoff = (time.time() if now is None else now) - self.retention_seconds
        for candidate in self.path.parent.iterdir():
            if candidate == self.active_path:
                continue
            if not (self.archive_pattern.fullmatch(candidate.name) or
                    self.legacy_pattern.fullmatch(candidate.name)):
                continue
            try:
                if candidate.is_symlink() or not candidate.is_file():
                    continue
                if candidate.stat().st_mtime <= cutoff:
                    candidate.unlink()
                    console('Removed expired archive: ' + str(candidate))
            except FileNotFoundError:
                pass
            except OSError as exc:
                console('WARNING: Could not remove {}: {}'.format(candidate, exc))

    def maintenance(self):
        now = time.monotonic()
        if now >= self.next_maintenance:
            self.cleanup()
            self.next_maintenance = time.monotonic() + CLEANUP_INTERVAL
        if now >= self.next_rotation:
            self.rotate()

    def write(self, line):
        self.maintenance()
        self.stream.write(line)
        # TextIOWrapper.flush also flushes the GzipFile using Z_SYNC_FLUSH.
        # This exposes compressed bytes without waiting for rotation/close.
        self.stream.flush()

    def close(self):
        stream, self.stream = self.stream, None
        if stream is not None:
            stream.close()


def safe_close(output):
    if output is not None:
        try:
            output.close()
        except OSError as exc:
            console('WARNING: Could not close output file: ' + str(exc))


class Diagnostics:
    """Mirror messages to stderr and separate compressed diagnostic files."""

    def __init__(self, path, days, interval, compression_level=6):
        self.path, self.days, self.interval = path, days, interval
        self.compression_level = compression_level
        self.output = None

    def report(self, message):
        console(message)
        try:
            if self.output is None:
                self.output = RetainedLogs(self.path, self.days, self.interval,
                                           self.compression_level)
            stamp = datetime.now().astimezone().isoformat(timespec='seconds')
            self.output.write('{} {}\n'.format(stamp, message))
        except OSError as exc:
            console('WARNING: Diagnostic file unavailable: ' + str(exc))
            safe_close(self.output)
            self.output = None

    def maintenance(self):
        if self.output is not None:
            try:
                self.output.maintenance()
            except OSError as exc:
                console('WARNING: Diagnostic maintenance failed: ' + str(exc))
                safe_close(self.output)
                self.output = None

    def close(self):
        safe_close(self.output)
        self.output = None


def read_stream(stream, source, messages, stop):
    def put(payload):
        while not stop.is_set():
            try:
                messages.put((source, payload), timeout=0.5)
                return
            except queue.Full:
                pass
    try:
        for line in stream:
            if stop.is_set():
                break
            put(line)
    except Exception as exc:
        put(exc)
    finally:
        put(None)


def end_process(process, readers, reader_stop, diagnostics):
    reader_stop.set()
    if process is not None:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                diagnostics.report('WARNING: Client did not stop; killing it.')
                process.kill()
                process.wait(timeout=5)
        for reader in readers:
            reader.join(timeout=2)
        for pipe, reader in zip((process.stdout, process.stderr), readers):
            if pipe is not None and not reader.is_alive():
                pipe.close()


def build_command(args, last_timestamp):
    command = [args.cli]
    if args.context:
        command += ['--context', args.context]
    command += ['logs', '-n', args.namespace, 'deployment/' + args.deployment,
                '--follow', '--timestamps=true', '--tail=-1']
    if args.container:
        command += ['-c', args.container]
    command += (['--since-time=' + last_timestamp] if last_timestamp
                else ['--since=' + args.since])
    return command


def wait_before_retry(seconds, output, diagnostics, shutdown):
    deadline = time.monotonic() + seconds
    while not shutdown.is_set():
        diagnostics.maintenance()
        if output is not None:
            try:
                output.maintenance()
            except OSError as exc:
                diagnostics.report('WARNING: Output maintenance failed: ' + str(exc))
                safe_close(output)
                output = None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        shutdown.wait(min(0.25, remaining))
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('-n', '--namespace', required=True)
    parser.add_argument('-d', '--deployment', required=True,
                        help='Deployment name, without the deployment/ prefix')
    parser.add_argument('-c', '--container', help='Container name, if needed')
    parser.add_argument('--cli', choices=['kubectl', 'oc'], default='kubectl')
    parser.add_argument('--context', help='Optional kubeconfig context')
    parser.add_argument('--since', default='10m', help='Initial history (default: 10m)')
    parser.add_argument('--sleep', type=positive, default=15,
                        help='File rotation interval in seconds; also the default retry delay')
    parser.add_argument('--retry-delay', type=positive,
                        help='Reconnect delay in seconds (default: value of --sleep)')
    parser.add_argument('--retention-days', type=positive_integer, default=7,
                        help='Retention since last modification (default: 7 days)')
    parser.add_argument('--gzip-level', type=gzip_level, default=6,
                        help='Gzip compression level: 1=fast, 9=small (default: 6)')
    parser.add_argument('-o', '--output', default='dex-app-api.log',
                        help='Base name; datetime and .gz are added. A final .gz is optional')
    args = parser.parse_args()
    if not shutil.which(args.cli):
        parser.error('Executable not found: ' + args.cli)
    for value in (args.namespace, args.deployment, args.container or ''):
        if '<' in value or '>' in value:
            parser.error('Replace angle-bracket placeholders with actual resource names.')
    if args.deployment.startswith('deployment/'):
        parser.error('Pass the Deployment name without the deployment/ prefix.')
    retry_delay = args.sleep if args.retry_delay is None else args.retry_delay
    path = normalized_base(Path(args.output).expanduser().absolute())
    diagnostic_path = path.with_name(path.stem + '.diagnostic' + path.suffix)
    diagnostics = Diagnostics(diagnostic_path, args.retention_days, args.sleep,
                              args.gzip_level)
    shutdown = threading.Event()

    def stop_capture(signum, frame):
        shutdown.set()

    signal.signal(signal.SIGINT, stop_capture)
    signal.signal(signal.SIGTERM, stop_capture)
    output = None
    last_timestamp = None
    attempt = 0
    diagnostics.report(
        'Capture started. Rotation: {} s; retry delay: {} s; retention: {} days. '
        'Cleanup runs at startup and every {} s while running.'
        .format(args.sleep, retry_delay, args.retention_days, CLEANUP_INTERVAL))
    diagnostics.report(
        'Direct gzip compression enabled at level {} for capture and diagnostic files. '
        'Compressed bytes are flushed after every line; no plain-text staging file is used. '
        'Validate gzip integrity only after rotation or graceful shutdown.'
        .format(args.gzip_level))
    diagnostics.report(
        'Retrying client errors indefinitely, including authentication and missing resources. '
        'Permanent errors still require operator action. Use SIGINT or SIGTERM to stop.')
    diagnostics.report(
        'Each connection resolves the Deployment again and selects one replica; '
        'replicas are not aggregated. Reconnects can duplicate boundary lines. '
        'The last successfully flushed timestamp is kept in memory only.')
    diagnostics.report(
        'Run only one capture per base output path. Diagnostic files also rotate and expire. '
        'A console file created by shell redirection is not managed by this script. '
        'Existing plain-text archives are not converted, but matching ones still expire.')
    try:
        while not shutdown.is_set():
            process = None
            readers = []
            reader_stop = threading.Event()
            attempt += 1
            try:
                if output is None:
                    output = RetainedLogs(path, args.retention_days, args.sleep,
                                          args.gzip_level)
                command = build_command(args, last_timestamp)
                diagnostics.report('Connection attempt {}. Command: {}'.format(
                    attempt, ' '.join(shlex.quote(part) for part in command)))
                process = subprocess.Popen(
                    command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, encoding='utf-8', errors='replace', bufsize=1)
                messages = queue.Queue(maxsize=1024)
                for name, stream in [('stdout', process.stdout), ('stderr', process.stderr)]:
                    reader = threading.Thread(target=read_stream,
                                              args=(stream, name, messages, reader_stop),
                                              daemon=True)
                    readers.append(reader)
                    reader.start()
                ended = set()
                while len(ended) < 2 and not shutdown.is_set():
                    output.maintenance()
                    diagnostics.maintenance()
                    try:
                        source, line = messages.get(timeout=0.25)
                    except queue.Empty:
                        continue
                    if line is None:
                        ended.add(source)
                    elif isinstance(line, Exception):
                        raise OSError('Could not read {}: {}'.format(source, line))
                    elif source == 'stderr':
                        diagnostics.report('[{} stderr] {}'.format(args.cli, line.rstrip()))
                    else:
                        output.write(line)
                        parts = line.split(maxsplit=1)
                        if parts and STAMP.fullmatch(parts[0]):
                            last_timestamp = parts[0]
                if not shutdown.is_set():
                    code = process.wait(timeout=5)
                    diagnostics.report('{} exited with code {}. Last saved timestamp: {}.'
                                       .format(args.cli, code, last_timestamp or 'none'))
            except Exception as exc:
                diagnostics.report('ERROR: Capture attempt failed: {}: {}'.format(
                    type(exc).__name__, exc))
                diagnostics.report(traceback.format_exc().rstrip())
                safe_close(output)
                output = None
            finally:
                try:
                    end_process(process, readers, reader_stop, diagnostics)
                except Exception as exc:
                    diagnostics.report('WARNING: Client cleanup failed: ' + str(exc))
            if not shutdown.is_set():
                diagnostics.report('Reconnecting in {} s. No retry limit.'.format(retry_delay))
                output = wait_before_retry(retry_delay, output, diagnostics, shutdown)
    finally:
        safe_close(output)
        diagnostics.report('Capture stopped. Retained log files preserved.')
        diagnostics.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())