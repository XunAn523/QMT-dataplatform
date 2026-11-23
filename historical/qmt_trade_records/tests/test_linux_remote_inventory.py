from historical.qmt_trade_records.operations import linux_remote_inventory as inventory


class Channel:
    def recv_exit_status(self):
        return 0


class Stream:
    def __init__(self, value):
        self.value = value
        self.channel = Channel()

    def read(self):
        return self.value.encode("utf-8")


class Ssh:
    def __init__(self):
        self.commands = []

    def exec_command(self, command, timeout):
        self.commands.append(command)
        if "docker inspect quant-postgres" in command:
            value = '["POSTGRES_USER=quant","POSTGRES_DB=market","POSTGRES_PASSWORD=secret"]'
            return Stream(""), Stream(value), Stream("")
        return Stream(""), Stream("ok\n"), Stream("")


def test_inventory_uses_fixed_read_only_commands():
    ssh = Ssh()

    result = inventory.collect_inventory(
        ssh, "/data/projects/test_home/data-platform"
    )

    assert set(result) == {
        "systemd_postgresql", "tcp_5432", "docker", "git_branch", "git_head",
        "git_remote", "git_status"
        , "quant_postgres_environment"
    }
    assert result["quant_postgres_environment"] == {
        "POSTGRES_USER": "quant",
        "POSTGRES_DB": "market",
        "POSTGRES_PASSWORD": "SET",
        "POSTGRES_PASSWORD_FILE": "NOT_SET",
    }
    assert all(
        value == "ok" for name, value in result.items()
        if name != "quant_postgres_environment"
    )
    assert not any(
        token in command for command in ssh.commands
        for token in (" rm ", "mv ", "mkdir", "install ", "systemctl enable")
    )
