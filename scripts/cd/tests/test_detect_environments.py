"""Which GitHub Environment each changed config runs in."""

import subprocess

import pytest

import detect_environments


def _git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


def _write(repo, env, github_env):
    path = repo / "environments" / env / "config.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"account:\n  name: {env}\n  github_environment: {github_env}\n")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "config", "user.email", "t@example.com")
    _git(tmp_path, "config", "user.name", "t")
    _git(tmp_path, "config", "commit.gpgsign", "false")
    _write(tmp_path, "staging", "staging")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "base")
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _base(repo):
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()


def _commit(repo):
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "change")


def _outputs(capsys):
    return dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines() if "=" in line)


def test_pr_rejects_a_change_of_github_environment(repo, capsys):
    base = _base(repo)
    _write(repo, "staging", "production")
    _commit(repo)
    with pytest.raises(SystemExit):
        detect_environments.main(["--pr-base", base])
    assert "github_environment changes to 'production'" in capsys.readouterr().err


def test_pr_runs_an_existing_config_in_its_github_environment(repo, capsys):
    base = _base(repo)
    _write(repo, "staging", "staging")
    (repo / "environments" / "staging" / "config.yaml").write_text(
        "account:\n  name: staging\n  github_environment: staging\n# edited\n"
    )
    _commit(repo)
    detect_environments.main(["--pr-base", base])
    assert _outputs(capsys)["items"] == '[{"config_env": "staging", "github_env": "staging"}]'


def test_pr_runs_a_new_config_in_the_github_environment_it_names(repo, capsys):
    base = _base(repo)
    _write(repo, "check", "example")
    _commit(repo)
    detect_environments.main(["--pr-base", base])
    assert _outputs(capsys)["items"] == '[{"config_env": "check", "github_env": "example"}]'


def test_dispatch_runs_the_named_config_in_its_github_environment(repo, capsys):
    _write(repo, "check", "example")
    detect_environments.main(["--env", "check"])
    out = _outputs(capsys)
    assert out["has_changes"] == "true"
    assert out["items"] == '[{"config_env": "check", "github_env": "example"}]'


def test_dispatch_of_a_missing_config_fails(repo):
    with pytest.raises(SystemExit):
        detect_environments.main(["--env", "nope"])


def test_pr_emits_the_pr_base_as_base_sha(repo, capsys):
    base = _base(repo)
    _write(repo, "check", "example")
    _commit(repo)
    detect_environments.main(["--pr-base", base])
    assert _outputs(capsys)["base_sha"] == base


@pytest.mark.parametrize("args", [[], ["--env", "staging"]])
def test_push_and_dispatch_emit_the_same_diff_base_as_base_sha(repo, capsys, monkeypatch, args):
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    base = _base(repo)
    _write(repo, "staging", "staging")
    (repo / "environments" / "staging" / "config.yaml").write_text("account:\n  name: staging\n# edited\n")
    _commit(repo)
    detect_environments.main(args)
    assert _outputs(capsys)["base_sha"] == base
