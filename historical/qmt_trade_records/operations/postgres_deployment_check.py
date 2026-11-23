"""Read-only catalog checks; never retrieve the container password."""
import json
import os
import shlex

from ..delivery.windows_sftp_sender import config_from_environment, connect_sftp


def execute(ssh, command):
    stdin, stdout, stderr = ssh.exec_command(command, timeout=30)
    stdin.close()
    output = stdout.read().decode('utf-8')
    error = stderr.read().decode('utf-8')
    if stdout.channel.recv_exit_status():
        raise RuntimeError(error)
    return output.strip()


def main():
    ssh, sftp = connect_sftp(config_from_environment(os.environ))
    sftp.close()
    try:
        admin = execute(ssh, 'docker exec quant-postgres printenv POSTGRES_USER')
        if not admin:
            raise ValueError('POSTGRES_USER is unset; administrator must be confirmed')
        query = "SELECT 'database', datname FROM pg_database WHERE datname='qmt_trade_records' UNION ALL SELECT 'role', rolname FROM pg_roles WHERE rolname='qmt_trade_records';"
        command = 'docker exec quant-postgres psql -X -w -U ' + shlex.quote(admin)
        command += ' -d postgres -v ON_ERROR_STOP=1 -At -c ' + shlex.quote(query)
        catalog = execute(ssh, command)
        print(json.dumps({'status': 'CATALOG_CHECK_PASS', 'admin': admin,
                          'existing_targets': catalog}, ensure_ascii=False))
    finally:
        ssh.close()


if __name__ == '__main__':
    main()
