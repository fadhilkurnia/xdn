"""
pb_app_configs.py — Consolidated app configuration registry for PB benchmark scripts.

Maps short app names to their configuration (images, YAML, JVM args, workload
parameters) and provides app-specific setup/seed/readiness functions behind
generic dispatcher interfaces.

Replaces the per-app _common.py modules:
  - run_load_pb_wordpress_common.py
  - run_load_pb_bookcatalog_common.py
  - run_load_pb_hotelres_common.py
  - run_load_pb_synth_common.py
  - run_load_pb_tpcc_reflex.py (constants + helpers)
"""

import base64
import json
import os
import random
import re
import subprocess
import time

import requests

# ── Shared constants ─────────────────────────────────────────────────────────

ADMIN_USER = "admin"
ADMIN_PASSWORD = "AdminPass123!"
ADMIN_EMAIL = "admin@example.com"
SITE_TITLE = "WordPress XDN Test"

# Module-level state set by enable_rest_auth()
_wp_app_password = None


# ═══════════════════════════════════════════════════════════════════════════════
#  APP_CONFIGS — per-app configuration registry
# ═══════════════════════════════════════════════════════════════════════════════

APP_CONFIGS = {
    "wordpress": {
        "service_name": "wordpress",
        "yaml": "../xdn-cli/examples/wordpress.yaml",
        "images": ["mysql:8.4.0", "wordpress:6.5.4-apache"],
        "gp_config": "../conf/gigapaxos.xdn.wordpress-pb.cloudlab.properties",
        "gp_jvm_args": (
            "-DSYNC=true "
            "-DPB_N_PARALLEL_WORKERS=256 "
            "-DPB_CAPTURE_ACCUMULATION_US=100 "
            "-DHTTP_FORCE_KEEPALIVE=true "
            "-DFUSELOG_DISABLE_COALESCING=true "
            "-DXDN_MIGRATE_WAIT_SEC=5 "
            "-DXDN_SKIP_INIT_SYNC=true "
            "-DPB_INLINE_EXECUTE=true"
        ),
        "timeout_app_sec": 600,
        "warmup_rate": 1500,
        "avg_latency_threshold_ms": 1000,
        "seed_count": 200,
        "workload": {
            "url_path": "/xmlrpc.php",
            "method": "POST",
            "content_type": "text/xml",
            "uses_payloads_file": True,
        },
        # distdb
        "distdb_backend": "semisync",
        # criu
        "criu_checkpoint_container": "wordpress-criu-mysql",
        "criu_app_port": 8080,
    },
    "bookcatalog": {
        "service_name": "svc",
        "yaml": "../xdn-cli/examples/bob-book-catalog-nondeterministic-service.yaml",
        "images": ["fadhilkurnia/xdn-bookcatalog-nd"],
        "gp_config": "../conf/gigapaxos.xdn.3way.cloudlab.properties",
        "gp_jvm_args": "-DPB_N_PARALLEL_WORKERS=32 -DPB_CAPTURE_ACCUMULATION_MS=1",
        "timeout_app_sec": 300,
        "warmup_rate": 1500,
        "avg_latency_threshold_ms": 1000,
        "seed_count": 200,
        "workload": {
            "url_path": "/api/books",
            "method": "POST",
            "content_type": "application/json",
            "payload": '{"title":"bench book","author":"bench author"}',
        },
        "distdb_backend": "rqlite",
        "criu_checkpoint_container": None,  # checkpoint entire app container
        "criu_app_port": 8080,
    },
    "tpcc": {
        "service_name": "tpcc",
        "yaml": "../xdn-cli/examples/tpcc.yaml",
        "images": ["postgres:17.4-bookworm", "fadhilkurnia/xdn-tpcc"],
        "gp_config": "../conf/gigapaxos.xdn.3way.cloudlab.properties",
        "gp_jvm_args": (
            "-DSYNC=true "
            "-DPB_N_PARALLEL_WORKERS=256 "
            "-DPB_CAPTURE_ACCUMULATION_US=100 "
            "-DHTTP_FORCE_KEEPALIVE=true "
            "-DFUSELOG_DISABLE_COALESCING=true "
            "-DXDN_MIGRATE_WAIT_SEC=5 "
            "-DXDN_SKIP_INIT_SYNC=true "
            "-DPB_INLINE_EXECUTE=true "
            "-DBATCHING_ENABLED=false"
        ),
        "timeout_app_sec": 600,
        "warmup_rate": 100,
        "avg_latency_threshold_ms": 3000,
        "seed_count": 10,  # NUM_WAREHOUSES
        "workload": {
            "url_path": "/orders",
            "method": "POST",
            "content_type": "application/json",
            "uses_payloads_file": True,
        },
        "distdb_backend": "pgsync",
    },
    "tpcc-java": {
        "service_name": "tpcc-java",
        "yaml": "../xdn-cli/examples/tpcc-java.yaml",
        "images": ["postgres:17.4-bookworm", "fadhilkurnia/xdn-tpcc-java"],
        "gp_config": "../conf/gigapaxos.xdn.tpcc-java-pb.cloudlab.properties",
        "gp_jvm_args": (
            "-DSYNC=true "
            "-DPB_N_PARALLEL_WORKERS=256 "
            "-DPB_CAPTURE_ACCUMULATION_US=100 "
            "-DHTTP_FORCE_KEEPALIVE=true "
            "-DFUSELOG_DISABLE_COALESCING=true "
            "-DXDN_MIGRATE_WAIT_SEC=5 "
            "-DXDN_SKIP_INIT_SYNC=true "
            "-DPB_INLINE_EXECUTE=true "
            "-DBATCHING_ENABLED=false"
        ),
        "timeout_app_sec": 600,
        "warmup_rate": 100,
        "avg_latency_threshold_ms": 3000,
        "seed_count": 10,  # NUM_WAREHOUSES
        "workload": {
            "url_path": "/orders",
            "method": "POST",
            "content_type": "application/json",
            "uses_payloads_file": True,
        },
        "distdb_backend": "pgsync",
    },
    "hotelres": {
        "service_name": "hotel-reservation",
        "yaml": "../xdn-cli/examples/hotel-reservation.yaml",
        "images": ["mongo:8.0.5-rc2-noble", "fadhilkurnia/xdn-hotel-reservation:latest"],
        "gp_config": "../conf/gigapaxos.xdn.3way.cloudlab.properties",
        "gp_jvm_args": "",  # no special JVM args
        "timeout_app_sec": 300,
        "warmup_rate": 1500,
        "avg_latency_threshold_ms": 1000,
        "seed_count": 500,  # reservation URLs
        "workload": {
            "url_path": "/reservation",
            "method": "POST",
            "content_type": None,
            "uses_urls_file": True,
        },
        "distdb_backend": "replmongo",
    },
    "synth": {
        "service_name": "synth",
        "yaml": "../xdn-cli/examples/synth-workload.yaml",
        "images": ["fadhilkurnia/xdn-synth-workload"],
        "gp_config": "../conf/gigapaxos.xdn.3way.cloudlab.properties",
        "gp_jvm_args": (
            "-DSYNC=true "
            "-DPB_N_PARALLEL_WORKERS=256 "
            "-DPB_CAPTURE_ACCUMULATION_US=100 "
            "-DHTTP_FORCE_KEEPALIVE=true "
            "-DFUSELOG_DISABLE_COALESCING=true "
            "-DXDN_MIGRATE_WAIT_SEC=5 "
            "-DXDN_SKIP_INIT_SYNC=true "
            "-DPB_INLINE_EXECUTE=true "
            "-DBATCHING_ENABLED=false"
        ),
        "timeout_app_sec": 300,
        "warmup_rate": 1500,
        "avg_latency_threshold_ms": 1000,
        "seed_count": 0,
        "workload": {
            "url_path": "/workload",
            "method": "POST",
            "content_type": "application/json",
        },
        "distdb_backend": "rqlite",
    },
}


# ═══════════════════════════════════════════════════════════════════════════════
#  WordPress helpers
# ═══════════════════════════════════════════════════════════════════════════════


def _wp_rest_auth_header():
    """Return the Authorization header value for WordPress REST API calls."""
    password = _wp_app_password or ADMIN_PASSWORD
    return "Basic " + base64.b64encode(f"{ADMIN_USER}:{password}".encode()).decode()


def _wp_create_post(host, port, service, title, content):
    """Create a single WordPress post via REST API. Returns post id or None."""
    r = requests.post(
        f"http://{host}:{port}/?rest_route=/wp/v2/posts",
        headers={
            "XDN": service,
            "Content-Type": "application/json",
            "Authorization": _wp_rest_auth_header(),
        },
        data=json.dumps({"title": title, "content": content, "status": "publish"}),
        timeout=15,
    )
    if r.status_code not in (200, 201):
        print(f"   ERROR: HTTP {r.status_code} — {r.text[:200]}")
        return None
    post_id = r.json().get("id")
    if post_id:
        return post_id
    print(f"   ERROR: no 'id' in response: {r.text[:200]}")
    return None


def _xmlrpc_editpost_payload(post_id, password=ADMIN_PASSWORD):
    """Generate a single-line XML-RPC wp.editPost payload."""
    return (
        '<?xml version="1.0"?>'
        "<methodCall>"
        "<methodName>wp.editPost</methodName>"
        "<params>"
        "<param><value><int>1</int></value></param>"
        f"<param><value><string>{ADMIN_USER}</string></value></param>"
        f"<param><value><string>{password}</string></value></param>"
        f"<param><value><int>{post_id}</int></value></param>"
        "<param><value><struct>"
        "<member><name>post_content</name>"
        "<value><string>Edit workload test content.</string></value></member>"
        "</struct></value></param>"
        "</params>"
        "</methodCall>"
    )


# ── WordPress write-request selector (wp.editPost vs wp.uploadFile) ──────────
#
# WP_REQUEST picks the XML-RPC call every WordPress payloads file is built from:
#   editpost (default): wp.editPost on one seeded post per line (unchanged).
#   upload            : wp.uploadFile of a tiny square JPEG (WP_UPLOAD_PX px,
#                       default 32), one unique file name per request,
#                       overwrite=false.
# Set it from a runner's --wp-request/--upload-px/--upload-count flags
# (add_wp_request_args + apply_wp_request_args) or from the environment
# (XDN_WP_REQUEST, XDN_WP_UPLOAD_PX, XDN_WP_UPLOAD_COUNT) before seeding.
#
# What one upload does inside WordPress 6.5 (wp_xmlrpc_server::mw_newMediaObject
# -> wp_upload_bits -> wp_insert_attachment -> wp_generate_attachment_metadata ->
# wp_create_image_subsizes / _wp_make_subsizes): it writes the original file,
# INSERTs the attachment row (wp_posts) plus _wp_attached_file and
# _wp_attachment_metadata (wp_postmeta), then, for every registered sub-size
# SMALLER than the source, writes one resized file and UPDATEs
# _wp_attachment_metadata (one autocommit each). image_resize_dimensions()
# returns false when a sub-size is not smaller than the source, so that size is
# skipped silently. The default sub-sizes (twentytwentyfour adds none) are
# thumbnail 150x150 (crop), medium 300, medium_large 768 (width), large 1024,
# 1536x1536 and 2048x2048; a source > 2560 px also gets a "-scaled" copy. So a
# square N px upload produces 1 + k files and 3 + k MySQL commits, where k is
# the number of {150, 300, 768, 1024, 1536, 2048} strictly below N:
#   N = 32 (default) -> k = 0: 1 file, 3 commits (metadata still computed:
#                       width/height/filesize/image_meta, empty "sizes")
#   1600x1200 (papers/diffuse-paper/data/sec2/wordpress-trace/run_trace.sh)
#                    -> k = 5: 6 files, 8 commits (measured: upload_files.txt,
#                       wp_request_summary.csv)
# The generated JPEG is not a photo (flat colour), so each file is ~0.6 KB at
# 32 px and GD/Imagick resizes are cheap; use --upload-px to add sub-sizes.

# loginedit: each iteration = 2 requests from the same load client, alternating
#   (1) POST /wp-login.php, form body log=u<K>&pwd=WP_LOGIN_USER_PASSWORD&
#       wp-submit=Log+In&testcookie=1 as subscriber u<K> (K rotates over the
#       WP_LOGIN_USER_COUNT users seeded by seed_wordpress_users), and
#   (2) the same single-line XML-RPC wp.editPost as editpost, on seeded post K.
#   Every request carries Content-Type: application/x-www-form-urlencoded and
#   Cookie: wordpress_test_cookie=WP%20Cookie%20check (+ the XDN header).
#   wp-login.php (6.5) rejects a login with testcookie=1 but no
#   wordpress_test_cookie (WP_Error 'test_cookie'); a successful login answers
#   302 (redirect to wp-admin/profile.php for a subscriber: wp_redirect + exit)
#   after wp_set_auth_cookie -> WP_Session_Tokens::create -> one usermeta write
#   (session_tokens), a failed one answers 200 with the login form. So the load
#   client runs with XDN_NO_REDIRECT=1 (3xx = success, the redirect is not
#   followed) and XDN_PER_URL_STATS=1 (per-path stats + status counts, so a
#   200 on /wp-login.php = a failed login is visible). xmlrpc.php reads the raw
#   body from php://input (not $_POST), which PHP fills for any content type
#   except multipart/form-data, so the form content type does not change the
#   wp.editPost call (PHP additionally parses the XML body into a meaningless
#   $_POST entry that xmlrpc.php ignores).
WP_REQUEST_KINDS = ("editpost", "upload", "loginedit")
WP_REQUEST = os.environ.get("XDN_WP_REQUEST", "editpost")
WP_UPLOAD_PX = int(os.environ.get("XDN_WP_UPLOAD_PX", "32"))
# 0 = derive from the runner's rate/warmup/duration (see apply_wp_request_args)
WP_UPLOAD_COUNT = int(os.environ.get("XDN_WP_UPLOAD_COUNT", "0"))
WP_UPLOAD_DEFAULT_COUNT = 1000

# get_latency_at_rate.go replaces this token in every request body with a
# per-process run tag + request sequence number ("s" for its sanity request),
# so file names stay unique even though warmup and measurement are separate
# go runs over the same payloads file (each restarts at line 0).
XDN_UNIQ_TOKEN = "__XDN_UNIQ__"

# loginedit users (subscribers u0..u<N-1>, one shared password)
WP_LOGIN_USER_COUNT = 200
WP_LOGIN_USER_PASSWORD = "UserPass123!"
WP_LOGIN_PATH = "/wp-login.php"
WP_XMLRPC_PATH = "/xmlrpc.php"
WP_URLS_FILENAME = "wordpress_urls.txt"   # written next to the payloads file
WP_FORM_CONTENT_TYPE = "application/x-www-form-urlencoded"
WP_TEST_COOKIE = "wordpress_test_cookie=WP%20Cookie%20check"

# 32x32 flat-colour baseline JPEG (646 bytes, Pillow 11 quality=90), used when
# Pillow is not installed and WP_UPLOAD_PX == 32.
_TINY_JPEG_32_B64 = (
    "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAMCAgMCAgMDAwMEAwMEBQgFBQQEBQoHBwYIDAoMDAsK"
    "CwsNDhIQDQ4RDgsLEBYQERMUFRUVDA8XGBYUGBIUFRT/2wBDAQMEBAUEBQkFBQkUDQsNFBQUFBQU"
    "FBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBT/wAARCAAgACADASIA"
    "AhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQA"
    "AAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3"
    "ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWm"
    "p6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEA"
    "AwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSEx"
    "BhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElK"
    "U1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3"
    "uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwD53ooo"
    "r99PzcKKKKACiiigAooooA//2Q=="
)


def tiny_jpeg_b64(px=None):
    """Base64 of a px x px flat-colour JPEG (default WP_UPLOAD_PX).

    Generated with Pillow when available; otherwise the embedded 32x32 JPEG is
    returned (with a warning if a different size was asked for)."""
    px = WP_UPLOAD_PX if px is None else int(px)
    try:
        import io
        from PIL import Image
        buf = io.BytesIO()
        Image.new("RGB", (px, px), (40, 80, 160)).save(buf, "JPEG", quality=90)
        return base64.b64encode(buf.getvalue()).decode()
    except ImportError:
        if px != 32:
            print(f"   WARNING: Pillow not installed; using the embedded 32x32 JPEG "
                  f"instead of {px}x{px}")
        return _TINY_JPEG_32_B64


def _xmlrpc_uploadfile_payload(name, bits_b64, password=ADMIN_PASSWORD,
                               mime="image/jpeg"):
    """Generate a single-line XML-RPC wp.uploadFile payload (overwrite=false).

    Same call shape as run_trace.sh's upload_req (name, type, bits) plus an
    explicit overwrite=false."""
    return (
        '<?xml version="1.0"?>'
        "<methodCall>"
        "<methodName>wp.uploadFile</methodName>"
        "<params>"
        "<param><value><int>1</int></value></param>"
        f"<param><value><string>{ADMIN_USER}</string></value></param>"
        f"<param><value><string>{password}</string></value></param>"
        "<param><value><struct>"
        f"<member><name>name</name><value><string>{name}</string></value></member>"
        f"<member><name>type</name><value><string>{mime}</string></value></member>"
        f"<member><name>bits</name><value><base64>{bits_b64}</base64></value></member>"
        "<member><name>overwrite</name><value><boolean>0</boolean></value></member>"
        "</struct></value></param>"
        "</params>"
        "</methodCall>"
    )


def wp_upload_count_for(rate, duration_sec, warmup_sec, warmup_rate=None):
    """Payload lines for one warmup + measurement: rate*(warmup+duration)*1.2."""
    wr = rate if warmup_rate is None else warmup_rate
    return max(10, int((rate * duration_sec + wr * warmup_sec) * 1.2 + 0.999))


def add_wp_request_args(parser):
    """Add --wp-request / --upload-px / --upload-count to a runner's argparse."""
    parser.add_argument(
        "--wp-request", choices=WP_REQUEST_KINDS, default=WP_REQUEST,
        help="WordPress write request: editpost = XML-RPC wp.editPost on the seeded "
             "posts, upload = XML-RPC wp.uploadFile of a tiny JPEG, loginedit = "
             "alternating POST /wp-login.php (seeded subscriber u<K>) and wp.editPost "
             f"(default {WP_REQUEST}; env XDN_WP_REQUEST)")
    parser.add_argument(
        "--upload-px", type=int, default=WP_UPLOAD_PX,
        help=f"side of the square JPEG for --wp-request upload (default {WP_UPLOAD_PX}; "
             "sub-sizes only appear above 150/300/768/1024/1536/2048 px)")
    parser.add_argument(
        "--upload-count", type=int, default=WP_UPLOAD_COUNT,
        help="upload payload lines (default: rate*(warmup+duration)*1.2)")


def apply_wp_request_args(args, default_count=None):
    """Set the module-level WordPress request config from parsed runner args."""
    configure_wp_request(args.wp_request, args.upload_px,
                         args.upload_count or default_count)


def configure_wp_request(kind="editpost", upload_px=32, upload_count=None):
    global WP_REQUEST, WP_UPLOAD_PX, WP_UPLOAD_COUNT
    if kind not in WP_REQUEST_KINDS:
        raise ValueError(f"unknown WordPress request {kind!r}; valid: {WP_REQUEST_KINDS}")
    WP_REQUEST, WP_UPLOAD_PX = kind, int(upload_px)
    WP_UPLOAD_COUNT = int(upload_count or 0)
    if kind == "upload":
        print(f"   [wordpress] write request = wp.uploadFile {WP_UPLOAD_PX}x{WP_UPLOAD_PX} "
              f"JPEG, {WP_UPLOAD_COUNT or WP_UPLOAD_DEFAULT_COUNT} payload lines")
    elif kind == "loginedit":
        print(f"   [wordpress] write request = alternating POST {WP_LOGIN_PATH} "
              f"(u0..u{WP_LOGIN_USER_COUNT - 1}) + wp.editPost")


def _wp_login_form_payload(k, password=WP_LOGIN_USER_PASSWORD):
    """Form body of POST /wp-login.php as seeded user u<k>."""
    from urllib.parse import quote_plus
    return (f"log=u{k}&pwd={quote_plus(password)}"
            "&wp-submit=Log+In&testcookie=1")


def wp_urls_path(payloads_path):
    """The loginedit urls file written next to a WordPress payloads file."""
    return os.path.join(os.path.dirname(os.path.abspath(str(payloads_path))),
                        WP_URLS_FILENAME)


def seed_wordpress_users(host, port, service=None, count=WP_LOGIN_USER_COUNT,
                         password=WP_LOGIN_USER_PASSWORD, request=None):
    """Create subscribers u0..u<count-1> via the REST API (POST /wp/v2/users).

    No-op (returns 0) unless request (default WP_REQUEST) is loginedit. Uses the
    same Basic auth as the post seeding (_wp_rest_auth_header: admin + the app
    password from enable_rest_auth / enable_rest_auth_k8s). service=None omits
    the XDN header (direct K8s access). An already existing user counts as
    created. Returns the number of users available."""
    if (request or WP_REQUEST) != "loginedit":
        return 0
    print(f"   [setup] Creating {count} subscriber users u0..u{count - 1} ...")
    headers = {"Content-Type": "application/json",
               "Authorization": _wp_rest_auth_header()}
    if service:
        headers["XDN"] = service
    ok = 0
    for k in range(count):
        body = json.dumps({"username": f"u{k}", "password": password,
                           "email": f"u{k}@example.com", "roles": ["subscriber"]})
        for attempt in range(1, 4):
            try:
                r = requests.post(f"http://{host}:{port}/?rest_route=/wp/v2/users",
                                  headers=headers, data=body, timeout=15)
                if r.status_code in (200, 201) or (
                        r.status_code == 400 and "existing_user" in r.text):
                    ok += 1
                    break
                print(f"   WARNING: user u{k} attempt {attempt}: HTTP "
                      f"{r.status_code} {r.text[:150]}")
            except Exception as e:
                print(f"   WARNING: user u{k} attempt {attempt} failed ({e})")
            time.sleep(2)
    print(f"   [setup] Users: {ok}/{count} available")
    if ok < count:
        print("   WARNING: some logins will fail (200 on /wp-login.php in per_url stats)")
    return ok


def wp_loginedit_go_args(payloads_path):
    """Extra get_latency_at_rate.go args for loginedit ([] otherwise).

    Returns the -urls-file (next to payloads_path) and the form Content-Type +
    test-cookie headers (later -H of the same key wins in the Go client), and
    sets XDN_NO_REDIRECT=1 / XDN_PER_URL_STATS=1 in os.environ so the Go
    subprocess inherits them."""
    if WP_REQUEST != "loginedit":
        return []
    os.environ["XDN_NO_REDIRECT"] = "1"
    os.environ["XDN_PER_URL_STATS"] = "1"
    return ["-H", f"Content-Type: {WP_FORM_CONTENT_TYPE}",
            "-H", f"Cookie: {WP_TEST_COOKIE}",
            "-urls-file", wp_urls_path(payloads_path)]


def write_wordpress_payloads(path, post_ids, request=None, password=ADMIN_PASSWORD):
    """Write the WordPress XML-RPC payloads file (one single-line call per line).

    request (default WP_REQUEST): editpost -> one wp.editPost per post id;
    upload -> WP_UPLOAD_COUNT wp.uploadFile calls named
    upload-<n>-__XDN_UNIQ__.jpg (post_ids unused); loginedit -> for
    K in 0..max(#users, #posts)-1 a login line for u<K % #users> followed by a
    wp.editPost line for post_ids[K % #posts], plus the matching urls file
    (wp_urls_path: /wp-login.php, /xmlrpc.php, ...). Returns the line count."""
    request = request or WP_REQUEST
    os.makedirs(os.path.dirname(os.path.abspath(str(path))), exist_ok=True)
    with open(path, "w") as fh:
        if request == "editpost":
            for pid in post_ids:
                fh.write(_xmlrpc_editpost_payload(pid, password) + "\n")
            n = len(post_ids)
        elif request == "upload":
            bits = tiny_jpeg_b64()
            n = WP_UPLOAD_COUNT or WP_UPLOAD_DEFAULT_COUNT
            for i in range(n):
                fh.write(_xmlrpc_uploadfile_payload(
                    f"upload-{i}-{XDN_UNIQ_TOKEN}.jpg", bits, password) + "\n")
        elif request == "loginedit":
            if not post_ids:
                raise ValueError("loginedit needs seeded post ids")
            pairs = max(WP_LOGIN_USER_COUNT, len(post_ids))
            with open(wp_urls_path(path), "w") as uf:
                for k in range(pairs):
                    fh.write(_wp_login_form_payload(k % WP_LOGIN_USER_COUNT) + "\n")
                    fh.write(_xmlrpc_editpost_payload(post_ids[k % len(post_ids)],
                                                      password) + "\n")
                    uf.write(f"{WP_LOGIN_PATH}\n{WP_XMLRPC_PATH}\n")
            n = 2 * pairs
            print(f"   [setup] Wrote {n} loginedit urls -> {wp_urls_path(path)}")
        else:
            raise ValueError(f"unknown WordPress request {request!r}")
    print(f"   [setup] Wrote {n} XML-RPC {request} payloads -> {path}")
    return n


def install_wordpress(host, port, service):
    """Submit the WordPress installation form."""
    print(f"   Submitting WordPress installation form to {host} ...")
    r = requests.post(
        f"http://{host}:{port}/wp-admin/install.php?step=2",
        data={
            "weblog_title":    SITE_TITLE,
            "user_name":       ADMIN_USER,
            "admin_password":  ADMIN_PASSWORD,
            "admin_password2": ADMIN_PASSWORD,
            "pw_weak":         "1",
            "admin_email":     ADMIN_EMAIL,
            "blog_public":     "1",
            "Submit":          "Install WordPress",
        },
        headers={"XDN": service},
        timeout=30,
        allow_redirects=True,
    )
    success = r.status_code == 200 and (
        "success" in r.text.lower() or "wp-login" in r.text.lower()
    )
    if success:
        print(f"   Installation succeeded (HTTP {r.status_code})")
    else:
        print(f"   Installation returned HTTP {r.status_code}")
        print(f"   Response snippet: {r.text[:500]}")
    return success


def enable_rest_auth(primary):
    """Enable WP REST API auth over HTTP using Application Passwords.

    Steps:
    1. Install a mu-plugin that sets wp_is_application_passwords_available=true
       (WP disables App Passwords on non-HTTPS by default).
    2. Create a WP Application Password for the admin user via PHP CLI.
    3. Store the generated password in module-level _wp_app_password.
    """
    global _wp_app_password
    # Get the WordPress web container ID
    r = subprocess.run(
        ["ssh", primary, "docker ps -q --filter ancestor=wordpress:6.5.4-apache"],
        capture_output=True, text=True,
    )
    cid = r.stdout.strip().split("\n")[0]
    if not cid:
        print(f"   ERROR: no running wordpress container on {primary}")
        return False

    # Step 1: install mu-plugin to allow Application Passwords on plain HTTP
    mu_plugin = (
        "<?php\n"
        "// Allow WP Application Passwords over plain HTTP (XDN benchmark).\n"
        "add_filter('wp_is_application_passwords_available', '__return_true');\n"
    )
    subprocess.run(
        ["ssh", primary,
         f"docker exec -i {cid} bash -c "
         f"'mkdir -p /var/www/html/wp-content/mu-plugins && "
         f"cat > /var/www/html/wp-content/mu-plugins/xdn-app-passwords.php'"],
        input=mu_plugin, text=True,
    )
    print(f"   mu-plugin installed: Application Passwords enabled on HTTP")

    # Step 2: create (or recreate) a WP Application Password named 'xdn-bench'
    php_script = (
        "<?php "
        "require('/var/www/html/wp-load.php'); "
        "$user = get_user_by('login', 'admin'); "
        "if (!$user) { echo 'ERROR:no_admin'; exit(1); } "
        "$existing = WP_Application_Passwords::get_user_application_passwords($user->ID); "
        "foreach ($existing as $ap) { "
        "  if ($ap['name'] === 'xdn-bench') "
        "    WP_Application_Passwords::delete_application_password($user->ID, $ap['uuid']); "
        "} "
        "list($new_password) = WP_Application_Passwords::create_new_application_password("
        "  $user->ID, ['name' => 'xdn-bench']); "
        "echo $new_password;"
    )

    def _is_valid_app_password(pw):
        """WP Application Passwords are 24 hex-like chars with spaces (e.g. 'abcd 1234 ...')."""
        if not pw or len(pw) < 10:
            return False
        # Must not contain HTML tags or common error markers
        if "<" in pw or "ERROR" in pw or "Fatal" in pw:
            return False
        # Should be alphanumeric + spaces only
        return bool(re.match(r'^[A-Za-z0-9 ]+$', pw))

    # Retry up to 5 times — WordPress may still be finishing installation
    for attempt in range(1, 6):
        result = subprocess.run(
            ["ssh", primary, f"docker exec -i {cid} php"],
            input=php_script, text=True, capture_output=True,
        )
        app_password = result.stdout.strip()
        if result.returncode == 0 and _is_valid_app_password(app_password):
            _wp_app_password = app_password
            print(f"   WP Application Password created (first 5 chars: {app_password[:5]}...)")
            return True
        snippet = (app_password or result.stderr or "(empty)")[:150]
        print(f"   Attempt {attempt}/5: invalid response: {snippet}")
        if attempt < 5:
            print(f"   Retrying in 10s ...")
            time.sleep(10)
    print(f"   ERROR creating app password after 5 attempts")
    return False


def disable_wp_cron(primary):
    """Disable WP-Cron and auto-updates to prevent 503 maintenance mode during benchmarks."""
    r = subprocess.run(
        ["ssh", primary, "docker ps -q --filter ancestor=wordpress:6.5.4-apache"],
        capture_output=True, text=True,
    )
    cid = r.stdout.strip().split("\n")[0]
    if not cid:
        print(f"   WARNING: no running wordpress container on {primary}, skipping WP cron disable")
        return

    # Insert before the "That's all, stop editing!" marker in wp-config.php
    cmd = (
        f"docker exec {cid} bash -c "
        "\"grep -q DISABLE_WP_CRON /var/www/html/wp-config.php || "
        "sed -i '/That.*stop editing/i "
        "define('\\''DISABLE_WP_CRON'\\'', true);\\n"
        "define('\\''AUTOMATIC_UPDATER_DISABLED'\\'', true);\\n"
        "define('\\''WP_AUTO_UPDATE_CORE'\\'', false);' "
        "/var/www/html/wp-config.php\""
    )
    result = subprocess.run(
        ["ssh", primary, cmd],
        capture_output=True, text=True,
    )
    if result.returncode == 0:
        print("   WP-Cron and auto-updates disabled in wp-config.php")
    else:
        print(f"   WARNING: failed to disable WP-Cron: {result.stderr.strip()}")


def check_rest_api(host, port, service, timeout_sec=120):
    """Verify REST API write access with Application Password (POST a draft post).

    Retries for up to timeout_sec seconds to handle WordPress maintenance mode
    (HTTP 503) that occurs briefly after initial installation while WP runs
    auto-update checks.
    """
    deadline = time.time() + timeout_sec
    last_status = None
    while time.time() < deadline:
        try:
            r = requests.post(
                f"http://{host}:{port}/?rest_route=/wp/v2/posts",
                headers={
                    "XDN": service,
                    "Content-Type": "application/json",
                    "Authorization": _wp_rest_auth_header(),
                },
                data=json.dumps({"title": "REST API check", "status": "draft"}),
                timeout=10,
            )
            last_status = r.status_code
            if r.status_code in (200, 201):
                print(f"   REST API available (HTTP {r.status_code})")
                return True
            if r.status_code in (500, 503):
                print(f"   REST API {r.status_code} (transient), retrying ...")
                time.sleep(5)
                continue
            # Any other non-success is a real failure
            print(f"   REST API NOT available (HTTP {r.status_code}): {r.text[:100]}")
            return False
        except Exception as e:
            print(f"   REST API check error: {e}, retrying ...")
            time.sleep(5)
    print(f"   REST API still unavailable after {timeout_sec}s (last HTTP {last_status})")
    return False


def tune_mysql(primary):
    """Tune MySQL InnoDB settings on the primary for write-heavy workloads.

    Increases buffer pool to 1GB (from default 128MB) to avoid page eviction
    during sustained high write rates, and reduces background I/O to minimize
    interference with foreground queries.
    """
    print("   [setup] Tuning MySQL InnoDB settings ...")
    # Find the MySQL container (the one running the mysql image)
    find_cmd = "docker ps --format '{{.Names}} {{.Image}}' | grep mysql | awk '{print $1}' | head -1"
    result = subprocess.run(
        ["ssh", primary, find_cmd],
        capture_output=True, text=True, timeout=10,
    )
    mysql_container = result.stdout.strip()
    if not mysql_container:
        print("   WARNING: Could not find MySQL container, skipping tuning")
        return

    tune_sql = (
        "SET GLOBAL innodb_buffer_pool_size=1073741824; "       # 1 GB
        "SET GLOBAL innodb_change_buffer_max_size=50; "          # allow more change buffering
        "SET GLOBAL innodb_max_dirty_pages_pct=90; "             # delay page flush (reduce background statediff)
        "SET GLOBAL innodb_max_dirty_pages_pct_lwm=80; "         # high-water mark before eager flush
        "SET GLOBAL innodb_io_capacity=200; "                    # limit background I/O (fewer flushes)
        "SET GLOBAL innodb_io_capacity_max=400; "                # cap burst I/O
        "SET GLOBAL innodb_lru_scan_depth=256; "                 # reduce per-second page cleaner work
    )
    tune_cmd = (
        f"docker exec {mysql_container} "
        f"mysql -psupersecret -e \"{tune_sql}\""
    )
    result = subprocess.run(
        ["ssh", primary, tune_cmd],
        capture_output=True, text=True, timeout=30,
    )
    if result.returncode == 0:
        print(f"   [setup] MySQL tuned on container {mysql_container}")
    else:
        print(f"   WARNING: MySQL tuning failed: {result.stderr.strip()}")
    # Give InnoDB a moment to resize the buffer pool
    time.sleep(2)


def setup_wordpress(primary, port, service):
    """Full WordPress setup: install, enable REST auth, disable cron, tune MySQL."""
    print("   [setup] Installing WordPress ...")
    if not install_wordpress(primary, port, service):
        print("ERROR: WordPress installation failed.")
        return False

    print("   [setup] Enabling REST API auth ...")
    if not enable_rest_auth(primary):
        print("ERROR: REST API auth setup failed.")
        return False

    print("   [setup] Disabling WP-Cron and auto-updates ...")
    disable_wp_cron(primary)

    print("   [setup] Checking REST API availability ...")
    if not check_rest_api(primary, port, service):
        print("ERROR: REST API not available.")
        return False

    tune_mysql(primary)
    return True


def seed_wordpress(primary, port, service, count, results_dir, request=None):
    """Create seed posts and write the XML-RPC payloads file (xmlrpc_payloads.txt).

    request (default WP_REQUEST, i.e. editpost unless configured): editpost =
    wp.editPost on the seeded posts; upload = wp.uploadFile lines (see
    write_wordpress_payloads). The same 200 posts are seeded either way, so the
    database starts identical for both workloads.

    Returns the list of created post IDs.
    """
    print(f"   [setup] Creating {count} seed posts ...")
    seed_ids = []
    for i in range(count):
        title = f"Seed Post {i + 1}"
        content = f"Seed content {i + 1}."
        pid = None
        for attempt in range(1, 4):
            try:
                pid = _wp_create_post(primary, port, service, title, content)
                if pid:
                    break
            except Exception as e:
                print(f"   WARNING: '{title}' attempt {attempt} failed ({e}), retrying ...")
                time.sleep(5)
        if pid:
            seed_ids.append(pid)
        else:
            print(f"   WARNING: seed post '{title}' failed, continuing")
    print(f"   [setup] Seed complete: {len(seed_ids)}/{count} posts created")
    # loginedit only: subscribers u0..u199 (no-op for editpost/upload)
    seed_wordpress_users(primary, port, service, request=request)

    # Write XML-RPC payloads file (editPost by default, or uploadFile)
    payloads_file = os.path.join(results_dir, "xmlrpc_payloads.txt")
    os.makedirs(results_dir, exist_ok=True)
    write_wordpress_payloads(payloads_file, seed_ids, request=request)
    return seed_ids


def check_wordpress_ready(host, port, service, timeout_sec=120):
    """Poll until WordPress REST API responds."""
    print(f"   Checking WordPress readiness on {host}:{port} ...")
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            r = requests.post(
                f"http://{host}:{port}/?rest_route=/wp/v2/posts",
                headers={
                    "XDN": service,
                    "Content-Type": "application/json",
                    "Authorization": _wp_rest_auth_header(),
                },
                data=json.dumps({"title": "health check", "status": "draft"}),
                timeout=10,
            )
            if r.status_code in (200, 201):
                print(f"   WordPress ready (HTTP {r.status_code})")
                return True
        except Exception:
            pass
        time.sleep(5)
    print(f"   TIMEOUT: WordPress not ready after {timeout_sec}s")
    return False


# ═══════════════════════════════════════════════════════════════════════════════
#  BookCatalog helpers
# ═══════════════════════════════════════════════════════════════════════════════


def setup_bookcatalog(primary, port, service):
    """No-op — bookcatalog is ready after deploy."""
    print("   [setup] BookCatalog: no setup needed (app ready after deploy)")
    return True


def seed_bookcatalog(primary, port, service, count, results_dir):
    """Seed the bookcatalog app with `count` books via POST /api/books."""
    print(f"   Seeding {count} books on {primary}:{port} ...")
    headers = {"Content-Type": "application/json"}
    if service:
        headers["XDN"] = service
    created = 0
    for i in range(count):
        try:
            r = requests.post(
                f"http://{primary}:{port}/api/books",
                json={"title": f"Book {i+1}", "author": f"Author {i+1}"},
                headers=headers,
                timeout=10,
            )
            if 200 <= r.status_code < 300:
                created += 1
            else:
                print(f"   WARNING: book {i+1} returned HTTP {r.status_code}")
        except Exception as e:
            print(f"   ERROR seeding book {i+1}: {e}")
    print(f"   Seeded {created}/{count} books.")
    return created


def check_bookcatalog_ready(host, port, service, timeout_sec=120):
    """Poll until bookcatalog responds on GET /api/books."""
    print(f"   Checking bookcatalog readiness on {host}:{port} ...")
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        headers = {}
        if service:
            headers["XDN"] = service
        try:
            r = requests.get(
                f"http://{host}:{port}/api/books",
                headers=headers,
                timeout=15,
            )
            if r.status_code == 200:
                print(f"   BookCatalog ready (HTTP {r.status_code})")
                return True
        except Exception:
            pass
        time.sleep(5)
    print(f"   TIMEOUT: bookcatalog not ready after {timeout_sec}s")
    return False


# ═══════════════════════════════════════════════════════════════════════════════
#  TPC-C helpers
# ═══════════════════════════════════════════════════════════════════════════════

# TPC-C constants
TPCC_NUM_WAREHOUSES = 10


def init_tpcc_db(host, port, service, warehouses=TPCC_NUM_WAREHOUSES, timeout=300):
    """Initialize TPC-C database by POSTing to /init_db endpoint.

    Seeding warehouses can be slow, so we use a generous timeout with retries.
    """
    print(f"   Initializing TPC-C DB ({warehouses} warehouses) via {host}:{port} ...")
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            r = requests.post(
                f"http://{host}:{port}/init_db",
                headers={"XDN": service, "Content-Type": "application/json"},
                json={"warehouses": warehouses},
                timeout=timeout,
            )
            if 200 <= r.status_code < 300:
                print(f"   DB initialized (HTTP {r.status_code}): {r.text[:200]}")
                return True
            last_err = f"HTTP {r.status_code}: {r.text[:200]}"
            print(f"   init_db returned {r.status_code}, retrying ...")
        except Exception as e:
            last_err = str(e)
            print(f"   init_db error: {e}, retrying ...")
        time.sleep(10)
    print(f"   ERROR: init_db failed after {timeout}s: {last_err}")
    return False


def generate_tpcc_payloads_file(path, num_warehouses=TPCC_NUM_WAREHOUSES, count=1000,
                                ol_cnt=5):
    """Generate a file of random New Order payloads for the Go load client.

    Each line is a JSON object: {"w_id": N, "c_id": M, "ol_cnt": K}
    - w_id: 1..num_warehouses
    - c_id: 1..num_warehouses*10
    - ol_cnt: fixed order line count (default 5, giving 4 + 4*5 = 24 SQL per request)
    """
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w") as fh:
        for _ in range(count):
            w_id = random.randint(1, num_warehouses)
            c_id = random.randint(1, num_warehouses * 10)
            fh.write(json.dumps({"w_id": w_id, "c_id": c_id, "ol_cnt": ol_cnt}) + "\n")
    print(f"   Generated {count} payloads (ol_cnt={ol_cnt}) -> {path}")


def check_tpcc_health(host, port, service, timeout_sec=120):
    """Poll until TPC-C app responds on GET /health."""
    print(f"   Checking TPC-C health via {host}:{port}/health ...")
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            r = requests.get(
                f"http://{host}:{port}/health",
                headers={"XDN": service},
                timeout=5,
            )
            if r.status_code == 200:
                print(f"   Health check OK (HTTP 200)")
                return True
        except Exception:
            pass
        time.sleep(5)
    print(f"   TIMEOUT: TPC-C health check failed after {timeout_sec}s")
    return False


def setup_tpcc(primary, port, service):
    """Initialize TPC-C database."""
    warehouses = APP_CONFIGS["tpcc"]["seed_count"]
    return init_tpcc_db(primary, port, service, warehouses=warehouses)


def seed_tpcc(primary, port, service, count, results_dir):
    """Generate New Order payloads file for load testing."""
    payloads_file = os.path.join(results_dir, "neworder_payloads.txt")
    os.makedirs(results_dir, exist_ok=True)
    generate_tpcc_payloads_file(payloads_file, num_warehouses=count, count=1000)
    return payloads_file


def check_tpcc_ready(host, port, service, timeout_sec=120):
    """Poll until TPC-C app responds on GET /health."""
    return check_tpcc_health(host, port, service, timeout_sec=timeout_sec)


# ═══════════════════════════════════════════════════════════════════════════════
#  HotelRes helpers
# ═══════════════════════════════════════════════════════════════════════════════


def generate_dummy_data(host, port, service=None):
    """Generate dummy hotel data by POSTing to /secret/generate."""
    print(f"   Generating dummy data on {host}:{port} ...")
    headers = {}
    if service:
        headers["XDN"] = service
    try:
        r = requests.post(
            f"http://{host}:{port}/secret/generate",
            headers=headers,
            timeout=60,
        )
        if r.status_code == 200:
            print(f"   Dummy data generated (HTTP {r.status_code})")
            return True
        else:
            print(f"   WARNING: /secret/generate returned HTTP {r.status_code}: {r.text[:200]}")
            return r.status_code < 500
    except Exception as e:
        print(f"   ERROR generating dummy data: {e}")
        return False


def generate_reservation_urls(host, port, output_file, count=500, service=None):
    """Generate a file with `count` randomized reservation POST URLs.

    Each URL has varied parameters to avoid row-lock contention:
    - hotelId: 1..80
    - inDate/outDate: random dates in 2015
    - customerName/username: Cornell_0..Cornell_500
    """
    print(f"   Generating {count} reservation URLs -> {output_file} ...")
    urls = []
    for i in range(count):
        hotel_id = random.randint(1, 80)
        # Random check-in date in 2015
        month = random.randint(4, 12)
        day_in = random.randint(1, 25)
        day_out = day_in + random.randint(1, 3)
        in_date = f"2015-{month:02d}-{day_in:02d}"
        out_date = f"2015-{month:02d}-{day_out:02d}"
        user_idx = random.randint(0, 500)
        username = f"Cornell_{user_idx}"

        url = (
            f"http://{host}:{port}/reservation"
            f"?inDate={in_date}&outDate={out_date}"
            f"&hotelId={hotel_id}&customerName={username}"
            f"&username={username}&password=1111111111&number=1"
        )
        urls.append(url)

    parent = os.path.dirname(output_file)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_file, "w") as fh:
        for url in urls:
            fh.write(url + "\n")
    print(f"   Done: {len(urls)} URLs written to {output_file}")
    return output_file


def setup_hotelres(primary, port, service):
    """Generate dummy hotel data."""
    return generate_dummy_data(primary, port, service)


def seed_hotelres(primary, port, service, count, results_dir):
    """Generate reservation URLs file for load testing."""
    urls_file = os.path.join(results_dir, "reservation_urls.txt")
    os.makedirs(results_dir, exist_ok=True)
    generate_reservation_urls(primary, port, urls_file, count=count, service=service)
    return urls_file


def check_hotelres_ready(host, port, service, timeout_sec=120):
    """Poll until hotel-reservation app responds on /hotels."""
    print(f"   Checking hotel-reservation readiness on {host}:{port} ...")
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        headers = {}
        if service:
            headers["XDN"] = service
        try:
            r = requests.get(
                f"http://{host}:{port}/hotels"
                f"?inDate=2015-04-09&outDate=2015-04-10&lat=38.0235&lon=-122.095",
                headers=headers,
                timeout=15,
            )
            if r.status_code == 200:
                print(f"   HotelRes ready (HTTP {r.status_code})")
                return True
        except Exception:
            pass
        time.sleep(5)
    print(f"   TIMEOUT: hotel-reservation not ready after {timeout_sec}s")
    return False


# ═══════════════════════════════════════════════════════════════════════════════
#  Synth helpers
# ═══════════════════════════════════════════════════════════════════════════════


def make_synth_workload_payload(txns=1, ops=1, write_size=100, autocommit=False):
    """Return a JSON payload string for POST /workload."""
    return json.dumps({
        "txns": txns, "ops": ops, "write_size": write_size,
        "autocommit": autocommit,
    })


def ensure_synth_images(hosts, ar_hosts=None):
    """Ensure the synth-workload Docker image is present on all given hosts."""
    synth_image = APP_CONFIGS["synth"]["images"][0]
    src = (ar_hosts or ["10.10.1.1"])[0]
    for host in hosts:
        check = subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", host,
             f"docker image inspect {synth_image}"],
            capture_output=True,
        )
        if check.returncode == 0:
            print(f"   {synth_image}: already on {host}")
            continue

        # Try to transfer from first AR host
        print(f"   {synth_image}: transferring {src} -> {host} ...")
        ret = os.system(
            f"ssh {src} 'docker save {synth_image}'"
            f" | ssh {host} 'docker load'"
        )
        if ret != 0:
            print(f"   ERROR: failed to transfer {synth_image} to {host}")
            return False
        print(f"   {synth_image}: done on {host}")
    return True


def setup_synth(primary, port, service):
    """No-op — synth workload needs no setup beyond deploy."""
    print("   [setup] Synth: no setup needed (app ready after deploy)")
    return True


def seed_synth(primary, port, service, count, results_dir):
    """No-op — synth workload generates data inline."""
    print("   [setup] Synth: no seeding needed")
    return None


def check_synth_ready(host, port, service, timeout_sec=120):
    """Poll until synth-workload responds on GET /health."""
    print(f"   Checking synth readiness on {host}:{port} ...")
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        headers = {}
        if service:
            headers["XDN"] = service
        try:
            r = requests.get(f"http://{host}:{port}/health", headers=headers, timeout=15)
            if r.status_code == 200:
                print(f"   Synth ready (HTTP {r.status_code})")
                return True
        except Exception:
            pass
        time.sleep(5)
    print(f"   TIMEOUT: synth not ready after {timeout_sec}s")
    return False


# ═══════════════════════════════════════════════════════════════════════════════
#  Generic dispatcher functions
# ═══════════════════════════════════════════════════════════════════════════════

_SETUP_DISPATCH = {
    "wordpress":   setup_wordpress,
    "bookcatalog": setup_bookcatalog,
    "tpcc":        setup_tpcc,
    "tpcc-java":   setup_tpcc,
    "hotelres":    setup_hotelres,
    "synth":       setup_synth,
}

_SEED_DISPATCH = {
    "wordpress":   seed_wordpress,
    "bookcatalog": seed_bookcatalog,
    "tpcc":        seed_tpcc,
    "tpcc-java":   seed_tpcc,
    "hotelres":    seed_hotelres,
    "synth":       seed_synth,
}

_CHECK_DISPATCH = {
    "wordpress":   check_wordpress_ready,
    "bookcatalog": check_bookcatalog_ready,
    "tpcc":        check_tpcc_ready,
    "tpcc-java":   check_tpcc_ready,
    "hotelres":    check_hotelres_ready,
    "synth":       check_synth_ready,
}


def setup_app(app_name, primary, port, service):
    """Dispatch to app-specific setup."""
    fn = _SETUP_DISPATCH.get(app_name)
    if fn is None:
        raise ValueError(f"Unknown app: {app_name!r}. Known: {list(_SETUP_DISPATCH)}")
    return fn(primary, port, service)


def seed_app(app_name, primary, port, service, count, results_dir):
    """Dispatch to app-specific seeding."""
    fn = _SEED_DISPATCH.get(app_name)
    if fn is None:
        raise ValueError(f"Unknown app: {app_name!r}. Known: {list(_SEED_DISPATCH)}")
    return fn(primary, port, service, count, results_dir)


def check_app_ready(app_name, host, port, service, timeout_sec=120):
    """Poll until app-specific readiness check passes."""
    fn = _CHECK_DISPATCH.get(app_name)
    if fn is None:
        raise ValueError(f"Unknown app: {app_name!r}. Known: {list(_CHECK_DISPATCH)}")
    return fn(host, port, service, timeout_sec=timeout_sec)


def get_workload_args(app_name, primary, port, service, results_dir):
    """Return the Go load client args for this app.

    Returns a dict with keys:
      - url: full URL for the load client
      - headers: list of ["-H", "key: value"] pairs
      - method: HTTP method ("-X", "POST")
      - extra_args: additional Go client flags (e.g. -payloads-file, -urls-file)
    """
    cfg = APP_CONFIGS.get(app_name)
    if cfg is None:
        raise ValueError(f"Unknown app: {app_name!r}. Known: {list(APP_CONFIGS)}")

    wl = cfg["workload"]
    svc = cfg["service_name"]
    url = f"http://{primary}:{port}{wl['url_path']}"

    headers = ["-H", f"XDN: {svc}"]
    loginedit = app_name == "wordpress" and WP_REQUEST == "loginedit"
    if loginedit:
        headers += ["-H", f"Content-Type: {WP_FORM_CONTENT_TYPE}",
                    "-H", f"Cookie: {WP_TEST_COOKIE}"]
    elif wl.get("content_type"):
        headers += ["-H", f"Content-Type: {wl['content_type']}"]

    extra_args = []
    if wl.get("uses_payloads_file"):
        # Determine payloads file path based on app
        if app_name == "wordpress":
            payloads_path = os.path.join(results_dir, "xmlrpc_payloads.txt")
        elif app_name in ("tpcc", "tpcc-java"):
            payloads_path = os.path.join(results_dir, "neworder_payloads.txt")
        else:
            payloads_path = os.path.join(results_dir, "payloads.txt")
        extra_args += ["-payloads-file", payloads_path]

    if wl.get("uses_urls_file"):
        urls_path = os.path.join(results_dir, "reservation_urls.txt")
        extra_args += ["-urls-file", urls_path]
    if loginedit:
        # alternating /wp-login.php, /xmlrpc.php (resolved against url's host)
        extra_args += ["-urls-file", os.path.join(results_dir, WP_URLS_FILENAME)]
        os.environ["XDN_NO_REDIRECT"] = "1"
        os.environ["XDN_PER_URL_STATS"] = "1"

    # Default body placeholder (Go client needs a positional arg even with payloads-file)
    if wl.get("payload"):
        body = wl["payload"]
    elif app_name in ("tpcc", "tpcc-java"):
        body = '{"w_id": 1, "c_id": 1}'
    elif app_name == "synth":
        body = make_synth_workload_payload()
    else:
        body = "placeholder"

    return {
        "url": url,
        "headers": headers,
        "method": ["-X", wl["method"]],
        "extra_args": extra_args,
        "body": body,
    }
