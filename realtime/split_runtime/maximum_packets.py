"""Bounded immutable maximum packets; formatting belongs to the private child."""
from base64 import b64encode
import json,zlib

BUDGET=32768

def freeze(row,strings):
    if len(row)>64:raise ValueError('maximum field budget')
    def scalar(value):
        if isinstance(value,str):
            if len(value.encode('utf8'))>BUDGET//2:raise ValueError('maximum string budget')
            return strings.get(value,value)
        if value is None or type(value) in (int,bool):return value
        raise ValueError('maximum scalar required')
    def pair(key,value):
        item=(scalar(key),value)
        return strings.get(item,item)
    return tuple(pair(key,tuple(pair(k,scalar(v)) for k,v in value.items())
        if key=='stages_ns' and isinstance(value,dict) else scalar(value)) for key,value in row.items())

def thaw(packet):
    return {key:dict(value) if key=='stages_ns' else value for key,value in packet}

def budget(scopes):
    # Share identical immutable strings between retained events. Numeric values
    # and tuple slots are charged separately; no compression or JSON on this path.
    strings={};seen=set();total=0
    def visit(value):
        nonlocal total
        if isinstance(value,str):
            if value not in strings:strings[value]=value;total+=len(value.encode('utf8'))+5
        elif isinstance(value,tuple):
            if id(value) in seen:return
            seen.add(id(value));total+=5+len(value)*8
            strings[value]=value
            for item in value:visit(item)
        elif value is None or type(value) is bool:total+=1
        elif type(value) is int:total+=9
        else:raise ValueError('maximum primitive required')
    for records in scopes.values():
        for packet,_ in records.values():visit(packet)
    return total,strings

def wire(scopes):
    # Called by the existing auxiliary health renderer, or explicit offline /
    # compatibility readers; never by record() on the WS send loop.
    encoded={};result={}
    for scope,rows in scopes.items():
        result[scope]={}
        for stage,(packet,elapsed) in rows.items():
            key=id(packet)
            if key not in encoded:
                encoded[key]=b64encode(zlib.compress(json.dumps(thaw(packet),separators=(',',':')).encode(),1)).decode('ascii')
            result[scope][stage]=dict(event_base64=encoded[key],maximum_stage_ns=elapsed)
    return dict(schema='book-maxima.zlib-json.v1',scopes=result)
