#!/usr/bin/env python3
"""
CICD Webhook Receiver - receives GitHub push events and triggers Kaniko builds.
Uses local volume for build context sharing.
"""

import os
import json
import logging
import asyncio
import base64
import subprocess
import shutil
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, Request, HTTPException
from kubernetes import client, config
from kubernetes.client.rest import ApiException

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="CICD Webhook Receiver")


@app.on_event("startup")
async def startup_event():
    """Clean up stale build artifacts on service startup to reclaim PVC space."""
    logger.info("Startup: cleaning old build artifacts (24h retention)")
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, cleanup_old_builds, "/context", 24)

# K8s configuration
NAMESPACE = os.getenv("CICD_NAMESPACE", "cicd")
REGISTRY_SECRET = os.getenv("REGISTRY_SECRET", "docker-registry-creds")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")

# In-cluster config
try:
    config.load_incluster_config()
except:
    config.load_kube_config()

core_api = client.CoreV1Api()
batch_api = client.BatchV1Api()
custom_api = client.CustomObjectsApi()

# Registry URL for Kaniko
REGISTRY_URL = "registry.trachanhtv.top:30500"
BUILDER_SA = "kaniko-builder"
BUILDER_VOLUME_SIZE = "20Gi"


def get_docker_config() -> dict:
    """Get Docker config from the registry secret."""
    try:
        secret = core_api.read_namespaced_secret(REGISTRY_SECRET, NAMESPACE)
        data = secret.data.get('.dockerconfigjson', '')
        if data:
            return json.loads(base64.b64decode(data).decode())
    except Exception as e:
        logger.warning(f"Could not read registry secret: {e}")
    
    registry_user = os.getenv("REGISTRY_USERNAME", "admin")
    registry_pass = os.getenv("REGISTRY_PASSWORD", "")
    auth = base64.b64encode(f"{registry_user}:{registry_pass}".encode()).decode()
    return {"auths": {REGISTRY_URL: {"auth": auth}}}


def ensure_pvc() -> str:
    """Ensure PVC exists for build context, return PVC name."""
    pvc_name = "kaniko-context"
    try:
        core_api.read_namespaced_persistent_volume_claim(pvc_name, NAMESPACE)
        logger.info(f"PVC {pvc_name} already exists")
        return pvc_name
    except ApiException as e:
        if e.status == 404:
            logger.info(f"Creating PVC {pvc_name}")
            pvc_manifest = {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": pvc_name, "namespace": NAMESPACE},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": BUILDER_VOLUME_SIZE}},
                    "storageClassName": "longhorn"
                }
            }
            core_api.create_namespaced_persistent_volume_claim(NAMESPACE, pvc_manifest)
            logger.info(f"PVC {pvc_name} created")
            return pvc_name
        raise


def cleanup_old_builds(context_dir: str = "/context", max_age_hours: int = 48):
    """Remove old build directories to free up PVC space."""
    try:
        cutoff = datetime.now().timestamp() - (max_age_hours * 3600)
        removed = 0
        freed_bytes = 0
        for entry in os.listdir(context_dir):
            path = os.path.join(context_dir, entry)
            if os.path.isdir(path):
                try:
                    mtime = os.path.getmtime(path)
                    if mtime < cutoff:
                        size = sum(
                            f.stat().st_size for f in path.rglob('*') if f.is_file()
                        ) if True else 0
                        shutil.rmtree(path)
                        removed += 1
                        freed_bytes += size
                        logger.info(f"Cleaned up old build artifact: {entry} ({size // 1024}KB)")
                except Exception as e:
                    logger.warning(f"Failed to clean {entry}: {e}")
        if removed > 0:
            logger.info(f"Cleanup complete: removed {removed} items, freed {freed_bytes // (1024*1024)}MB")
    except Exception as e:
        logger.warning(f"Cleanup failed: {e}")


# Deduplication: track in-flight builds to prevent concurrent same-commit builds
_in_flight_builds: dict[str, str] = {}


def clone_and_prepare_context(repo_name: str, branch: str, commit_sha: str) -> tuple[str, str]:
    """Clone repo and prepare build context. Returns (context_path, dockerfile_path)."""
    
    cleanup_old_builds(max_age_hours=24)
    
    timestamp = int(datetime.now().timestamp() * 1000)
    build_id = f"{repo_name.replace('/', '-')}-{commit_sha[:7]}-{timestamp}"
    context_path = f"/context/{build_id}"
    
    logger.info(f"Cloning {repo_name} branch {branch} commit {commit_sha}")
    
    clone_url = f"https://{GITHUB_TOKEN}@github.com/{repo_name}.git"
    
    try:
        result = subprocess.run(
            ["git", "clone", "--depth=1", "--branch", branch, clone_url, context_path],
            capture_output=True, text=True, timeout=120
        )
        if result.returncode != 0:
            logger.error(f"Git clone failed: {result.stderr}")
            result = subprocess.run(
                ["git", "clone", "--branch", branch, clone_url, context_path],
                capture_output=True, text=True, timeout=180
            )
            if result.returncode != 0:
                raise Exception(f"Git clone failed: {result.stderr}")
        
        os.chdir(context_path)
        result = subprocess.run(
            ["git", "fetch", "--depth=1", "origin", commit_sha],
            capture_output=True, text=True
        )
        if result.returncode == 0:
            subprocess.run(["git", "checkout", commit_sha], capture_output=True)
        
        logger.info(f"Cloned repo to {context_path}")
        
        # Find Dockerfile - check root first, then common subdirs
        dockerfile = "Dockerfile"
        if not os.path.exists("Dockerfile"):
            for subdir in ["", "backend", "."]:
                test_path = os.path.join(context_path, subdir, "Dockerfile") if subdir else os.path.join(context_path, "Dockerfile")
                if os.path.exists(test_path) and os.path.isfile(test_path):
                    dockerfile = f"{subdir}/Dockerfile" if subdir else "Dockerfile"
                    break
            if not any(os.path.exists(os.path.join(context_path, d, "Dockerfile")) for d in ["", "backend", "."]):
                raise Exception(f"Dockerfile not found in {repo_name}")
        
        logger.info(f"Using Dockerfile: {dockerfile}")
        os.sync()
        return context_path, dockerfile
        
    except Exception as e:
        logger.error(f"Failed to prepare context: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to prepare context: {e}")


def create_kaniko_pod_manifest(pod_name: str, context_path: str, image_name: str, commit_sha: str, repo_name: str, dockerfile: str = "Dockerfile") -> dict:
    """Create Kaniko pod manifest using direct context directory."""
    
    image_tag = commit_sha[:7]
    full_image = f"{REGISTRY_URL}/{image_name}:{image_tag}"
    
    docker_config = get_docker_config()
    docker_config_b64 = base64.b64encode(json.dumps(docker_config).encode()).decode()
    
    secret_name = f"kaniko-docker-{commit_sha[:7]}"
    try:
        secret_manifest = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": secret_name, "namespace": NAMESPACE},
            "type": "kubernetes.io/dockerconfigjson",
            "data": {".dockerconfigjson": docker_config_b64}
        }
        core_api.create_namespaced_secret(NAMESPACE, secret_manifest)
    except ApiException as e:
        if e.status != 409:
            raise
    
    # FIXED: Use context directory directly - no tar extraction needed
    # Kaniko reads directly from the PVC-mounted context directory
    container = {
        "name": "kaniko",
        "image": "gcr.io/kaniko-project/executor:debug",
        "command": [
            "/bin/sh", "-c",
            f"/kaniko/executor --dockerfile={dockerfile} --context={context_path} --destination={full_image} --force --log-format=text --verbosity=info --insecure-registry={REGISTRY_URL}"
        ],
        "resources": {
            "requests": {"cpu": "500m", "memory": "4Gi"},
            "limits": {"cpu": "4000m", "memory": "16Gi"}
        },
        "volumeMounts": [{"name": "context", "mountPath": "/context"}]
    }
    
    pod_manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "namespace": NAMESPACE,
            "labels": {
                "app": "kaniko",
                "repo": repo_name.replace("/", "-"),
                "commit": commit_sha[:7]
            }
        },
        "spec": {
            "restartPolicy": "Never",
            "serviceAccountName": BUILDER_SA,
            "containers": [container],
            "imagePullSecrets": [{"name": secret_name}],
            "volumes": [{"name": "context", "persistentVolumeClaim": {"claimName": "kaniko-context"}}]
        }
    }
    
    return pod_manifest


async def trigger_build(repo_full_name: str, branch: str, commit_sha: str, git_url: str):
    """Trigger a Kaniko build for the given repo."""
    
    repo_to_image = {
        "thienchidh/BullBear": "thienchidh/bullbear",
        "thienchidh/CodeVanAI": "thienchidh/codevanai",
        "thienchidh/ComplianceChecker": "thienchidh/compliancechecker",
        "thienchidh/HouseDesignAI": "thienchidh/housedesignai-backend",
        "thienchidh/LastWarAuto": "thienchidh/lastwarauto",
        "thienchidh/PriceMateAI": "thienchidh/pricemateai",
        "thienchidh/TheraNotes": "thienchidh/theranotes",
        "thienchidh/VideoBoostAI": "thienchidh/videoboostai",
        "thienchidh/ComicPlatformAI": "thienchidh/comicplatformai-backend",
    }
    
    image_name = repo_to_image.get(repo_full_name)
    
    if not image_name:
        logger.warning(f"No image mapping for {repo_full_name}")
        return
    
    logger.info(f"Triggering build: {image_name} @ {commit_sha[:7]}")
    
    build_key = f"{repo_full_name}@{commit_sha[:7]}"
    if build_key in _in_flight_builds:
        existing_pod = _in_flight_builds[build_key]
        logger.info(f"Build for {build_key} already in-flight as {existing_pod}")
        return {"status": "skipped", "reason": "duplicate build in progress", "pod": existing_pod}
    
    ensure_pvc()
    
    loop = asyncio.get_event_loop()
    context_path, dockerfile = await loop.run_in_executor(None, clone_and_prepare_context, repo_full_name, branch, commit_sha)
    
    import time
    ts = int(time.time())
    pod_name = f"kaniko-{image_name.replace('/', '-')}-{commit_sha[:7]}-{ts}"[:253]
    
    _in_flight_builds[build_key] = pod_name
    
    logger.info(f"Spawning Kaniko pod: {pod_name}")
    logger.info(f"  Context: {context_path}")
    logger.info(f"  Dockerfile: {dockerfile}")
    logger.info(f"  Image: {REGISTRY_URL}/{image_name}:{commit_sha[:7]}")
    
    pod_manifest = create_kaniko_pod_manifest(pod_name, context_path, image_name, commit_sha, repo_full_name, dockerfile)
    
    try:
        core_api.create_namespaced_pod(NAMESPACE, pod_manifest)
        logger.info(f"Created Kaniko pod: {pod_name}")
    except ApiException as e:
        logger.error(f"Failed to create pod: {e}")
        _in_flight_builds.pop(build_key, None)
        raise HTTPException(status_code=500, detail=f"Failed to spawn build: {e}")
    
    asyncio.create_task(wait_for_pod(pod_name, image_name, commit_sha, build_key))


async def wait_for_pod(pod_name: str, image_name: str, commit_sha: str, build_key: str = ""):
    """Wait for Kaniko pod to complete and check result."""
    try:
        while True:
            try:
                pod = core_api.read_namespaced_pod(pod_name, NAMESPACE)
                status = pod.status.phase
                logger.info(f"Pod {pod_name}: {status}")
                
                if status == "Succeeded":
                    logger.info(f"✅ Build succeeded: {image_name}:{commit_sha[:7]}")
                    break
                elif status == "Failed":
                    logger.error(f"❌ Build failed: {pod_name}")
                    try:
                        logs = core_api.read_namespaced_pod_log(pod_name, NAMESPACE, tail_lines=30)
                        logger.error(f"Pod logs:\n{logs}")
                    except:
                        pass
                    break
                elif status == "Running":
                    try:
                        logs = core_api.read_namespaced_pod_log(pod_name, NAMESPACE, tail_lines=5)
                        if logs:
                            logger.info(f"Logs: {logs[-500:]}")
                    except:
                        pass
            except Exception as e:
                logger.error(f"Error checking pod status: {e}")
            
            await asyncio.sleep(20)
    finally:
        if build_key and build_key in _in_flight_builds:
            del _in_flight_builds[build_key]


@app.post("/webhook")
async def handle_webhook(request: Request):
    try:
        payload = await request.json()
    except:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    
    event = payload.get("repository", {}).get("full_name", "unknown")
    branch = payload.get("ref", "").replace("refs/heads/", "")
    commit_sha = payload.get("after", "")[:40]
    git_url = payload.get("repository", {}).get("full_name", "")
    
    logger.info(f"Received webhook: repo={event}, branch={branch}, commit={commit_sha}")
    
    if not commit_sha or commit_sha == "0000000000000000000000000000000000000000":
        logger.info("Ignoring branch deletion event")
        return {"status": "ignored", "reason": "branch deletion"}
    
    if branch not in ["main", "master", "production"]:
        logger.info(f"Ignoring branch: {branch}")
        return {"status": "ignored", "reason": f"branch {branch} not tracked"}
    
    try:
        await trigger_build(event, branch, commit_sha, git_url)
        return {"status": "accepted", "repo": event, "commit": commit_sha}
    except Exception as e:
        logger.error(f"Build trigger failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def root():
    return {"service": "cicd-webhook", "version": "3.0"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
