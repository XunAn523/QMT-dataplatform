"""Inspect installed Hikyuu 2.8.3 importer entrypoints without importing them."""
import ast
import hashlib
import json
from pathlib import Path
import re

from test_qmt_isolated import BASE, PYTHON

FILES = {
    'pytdx_to_clickhouse.py': ('import_index_name','import_stock_name','import_data'),
    'pytdx_weight_to_clickhouse.py': ('pytdx_import_weight_to_clickhouse',),
    'pytdx_finance_to_clickhouse.py': ('pytdx_import_finance_to_clickhouse','history_finance_import_clickhouse'),
}
WRITE_CALLS = ('command','insert','execute','create_insert_context','remove')


def inspect_file(path, wanted):
    data=path.read_bytes()
    text=data.decode('utf-8')
    tree=ast.parse(text)
    report=dict(file=path.name,sha256=hashlib.sha256(data).hexdigest(),functions={})
    for node in tree.body:
        if not isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) or node.name not in wanted:
            continue
        calls=[]
        all_calls=set()
        for child in ast.walk(node):
            if not isinstance(child,ast.Call): continue
            name=ast.unparse(child.func)
            all_calls.add(name)
            if name.endswith(tuple('.'+part for part in WRITE_CALLS)) or name in ('import_data','import_index_name','import_stock_name'):
                calls.append(dict(line=child.lineno,call=name))
        function_text=ast.get_source_segment(text,node) or ''
        report['functions'][node.name]=dict(
            line=node.lineno,signature=ast.unparse(node.args),
            write_or_delegating_calls=calls,
            all_called_functions=sorted(all_calls),
            mentioned_tables=sorted(set(re.findall(r'hku_(?:base|data)\.[A-Za-z0-9_]+',function_text))),
            external_names=sorted(set(re.findall(r'\b(?:get_[A-Za-z0-9_]+|pytdx_[A-Za-z0-9_]+|history_finance_[A-Za-z0-9_]+)\b',function_text)))[:40])
    missing=set(wanted)-set(report['functions'])
    if missing: raise ValueError(f'Missing installed importer entrypoints in {path.name}: {sorted(missing)}')
    return report


def main():
    package=Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/data'
    result=dict(status='INSTALLED_SOURCE_SCOPE_ONLY_NO_NETWORK_OR_DATABASE',
                production_writes=False,modules=[])
    for filename,names in FILES.items():
        result['modules'].append(inspect_file(package/filename,names))
    output=BASE/'official_import_scope_20261014.json'
    output.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(result,ensure_ascii=False,indent=2))
    print('Report:',output)


if __name__=='__main__': main()
