"""Posts requests to a running Go Arc and records its answers. Needs `pip install msgpack` and `zstd`.

route_probe.py PORT OUT.json, once with ARC_SERVER_MAX_PAYLOAD_SIZE=1MB and once with 64MB; then
route_golden.py 1MB.json 64MB.json > ../route_golden_tests.blood
"""
import http.client, json, sys, os, struct, gzip, subprocess, base64
import msgpack
PORT=int(sys.argv[1]); OUT=sys.argv[2]
T=1633024800000
P=lambda o,**k: msgpack.packb(o,**k)
def zstd(b,*a): return subprocess.run(["zstd","-q","-c",*a],input=b,capture_output=True).stdout
col=lambda **c: {"m":"cpu","columns":{"time":[T,T+1],**c}}
def rawmap(*kv):  # duplicate keys
    return bytes([0x80|len(kv)])+b"".join(P(k)+(v if isinstance(v,bytes) else P(v)) for k,v in kv)
big=P({"m":"big","columns":{"time":[T],"s":["x"*2_000_000]}})
C=[]
def c(name,body,**h): C.append((name,body,h))
c("empty",b"")
c("col_ok",P(col(v=[1.5,2.5],h=["a","b"])))
c("col_tagkeys",P({**col(v=[1,2],h=["a","b"]),"tag_keys":["h"]}))
c("row_ok",P({"m":"r1","t":T,"h":"s1","fields":{"v":1.5},"tags":{"r":"e"}}))
c("row_array",P([{"m":"r1","t":T,"fields":{"v":1.5}},{"m":"r1","t":T,"fields":{"v":2.5}}]))
c("batch_mixed",P({"batch":[col(v=[1.5,2.5]),{"m":"r1","t":T,"fields":{"v":1.5}}]}))
c("array_empty",P([])); c("batch_empty",P({"batch":[]})); c("map_empty",P({}))
c("trailing_scalar",P(col(v=[1.5,2.5]))+b"\x01"); c("trailing_garbage",P(col(v=[1.5,2.5]))+b"\xc1\xff")
c("top_int",P(5)); c("top_str",P("hi")); c("top_nil",P(None)); c("top_u16",P(500)); c("top_float",P(1.5)); c("top_bin",P(b"ab")); c("top_bool",P(True))
c("top_c1",b"\xc1"); c("truncated",P(col(v=[1.5,2.5]))[:-3]); c("bigbin","".encode()+b"\xc6\x7f\xff\xff\xff")
c("int_key_map",P({1:2})); c("mixed_keys",b"\x82"+P("m")+P("x")+P(1)+P(2))
c("depth65",b"\x91"*65+b"\x01"); c("depth64",b"\x91"*64+b"\x01"); c("depth63",b"\x91"*63+b"\x01")
c("no_m",P({"columns":{"time":[T],"v":[1]}})); c("m_nil",P({"m":None,"fields":{"v":1}})); c("m_float",P({"m":1.5,"fields":{"v":1}})); c("m_empty",P({"m":"","columns":{"time":[T],"v":[1]}}))
c("m_int",P({"m":7,"columns":{"time":[T],"v":[1]}})); c("m_bad",P({"m":"a b","columns":{"time":[T],"v":[1]}})); c("m_unicode",P({"m":"é\n","columns":{"time":[T],"v":[1]}}))
c("m_129",P({"m":"a"*129,"columns":{"time":[T],"v":[1]}}))
c("m_badutf8",rawmap(("m",b"\xa2a\xff"),("columns",{"time":[T],"v":[1]})))
c("no_fields",P({"m":"r1","t":T})); c("fields_notmap",P({"m":"r1","t":T,"fields":5}))
c("compact_f",P({"m":"rf","t":T,"f":[1.5,"a",None]})); c("compact_f_notarr",P({"m":"rf","t":T,"f":"x"}))
c("cols_empty",P({"m":"cpu","columns":{}})); c("cols_notmap",P({"m":"cpu","columns":[1]})); c("cols_nonarray_only",P({"m":"cpu","columns":{"v":1}}))
c("len_mismatch",P({"m":"cpu","columns":{"time":[T,T],"v":[1]}}))
c("zero_len",P({"m":"cpu","columns":{"time":[],"v":[]}})); c("time_empty_only",P({"m":"cpu","columns":{"time":[]}}))
c("no_time",P({"m":"cpu","columns":{"v":[1.5]}})); c("time_nil",P({"m":"cpu","columns":{"time":[T,None],"v":[1,2]}})); c("time_nil0",P({"m":"cpu","columns":{"time":[None,T],"v":[1,2]}}))
c("time_str",P({"m":"cpu","columns":{"time":["x"],"v":[1]}})); c("time_float",P({"m":"cpu","columns":{"time":[1.6e9],"v":[1.5]}})); c("time_bool",P({"m":"cpu","columns":{"time":[True],"v":[1]}}))
c("row_t_str",P({"m":"r1","t":"x","fields":{"v":1.5}})); c("row_t_float",P({"m":"r1","t":1633024800.7,"fields":{"v":1.5}})); c("row_t_neg",P({"m":"r1","t":-5,"fields":{"v":1.5}})); c("row_t_zero",P({"m":"r1","t":0,"fields":{"v":1.5}})); c("row_no_t",P({"m":"r1","fields":{"v":1.5}}))
c("row_ts_ext",P({"m":"r1","t":msgpack.Timestamp(1633024800),"fields":{"v":1.5}})); c("ts_ext_col",P(col(v=[msgpack.Timestamp(1),msgpack.Timestamp(2)]))); c("ext_unknown",P(col(v=[msgpack.ExtType(5,b"a"),1]))); c("ext_ignored_key",P({**col(v=[1.5,2.5]),"zz":msgpack.ExtType(5,b"a")}))
c("ts_ext_badlen",P(col(v=[1,2]))[:-1]+b"\xc7\x03\xff\x01\x02\x03")
c("bin_col",P(col(b=[b"\x00\xff",None]))); c("f32_col",P(col(f=[1.5,2.5]),use_single_float=True)); c("f32_row",P({"m":"rf32","t":T,"fields":{"v":1.5}},use_single_float=True))
c("u64_big_col",P(col(u=[1,2**63]))); c("u64_big_first",P(col(u=[2**63,1]))); c("u64_big_row",P([{"m":"ru","t":T,"fields":{"v":2**63}},{"m":"ru","t":T,"fields":{"v":1}}]))
c("u64_in_float_col",P(col(uf=[1.5,2**63]))); c("float_in_int",P(col(fi=[1,2.9]))); c("nan_in_int",P(col(fi=[1,float("nan")]))); c("nan_float",P(col(ff=[float("nan"),1.0])))
c("mix_int_str",P(col(mx=[1,"a"]))); c("mix_str_int",P(col(mx=["a",1]))); c("mix_bool_int",P(col(mx=[True,1]))); c("mix_bin_str",P(col(mx=[b"a","b"]))); c("nested_arr",P(col(mx=[[1],[2]]))); c("nested_map",P(col(mx=[{"a":1},None]))); c("mix_float_str",P(col(mx=[1.5,"a"])))
c("mix_int8_neg",P(col(mx=["a",-3]))); c("mix_str_f32",P(col(mx=["a",1.5]),use_single_float=True)); c("mix_str_u16",P(col(mx=["a",500]))); c("mix_str_i16",P(col(mx=["a",-500])))
c("all_nil",P(col(n=[None,None]))); c("some_nil",P(col(v=[None,2.5])))
c("badutf8_value",P(col(v=[1.5,2.5]))[:0]+rawmap(("m","cpu"),("columns",rawmap(("time",[T]),("s",b"\x91\xa3a\xffb")))))
c("badutf8_colname",rawmap(("m","cpu"),("columns",b"\x82"+P("time")+P([T])+b"\xa2a\xff"+P([1]))))
c("nul_colname",P(col(**{"a\0b":[1,2]}))); c("time_alike",P(col(Time=[1,2]))); c("case_twin",P(col(Ab=[1,2],aB=[1,2]))); c("longname",P(col(**{"T"*300+"\0":[1,2]})))
c("empty_colname",P(col(**{"":[1,2]}))); c("underscore_col",P(col(_x=[1,2],v=[1.5,2.5])))
c("dup_m",rawmap(("m","dupa"),("m","dupb"),("columns",{"time":[T],"v":[1.5]}))); c("dup_col",rawmap(("m","dupc"),("columns",rawmap(("time",[T]),("v",[1.5]),("v",["s"])))))
c("batch_items_bad",P({"batch":[col(v=[1.5,2.5]),5,{"m":"q"},{"columns":{"v":[1]}},"s"]})); c("array_items_bad_only",P([5,"x",None])); c("array_batch_nested",P([{"batch":[col(v=[1.5,2.5])]},{"batch":[1]}]))
c("batch_not_array",P({"batch":5,"m":"cpu","columns":{"time":[T],"v":[1.5]}}))
c("batch_long_err",P([{"m":"q","columns":{"k"*400:[1],"time":[T,T]}}]))
c("row_type_conflict",P([{"m":"rc","t":T,"fields":{"v":1}},{"m":"rc","t":T,"fields":{"v":"s"}},{"m":"rc","t":T,"fields":{"v":True}},{"m":"rc","t":T,"fields":{"v":2.5}}]))
c("row_type_conflict_generic",P([{"m":"rg","t":T,"fields":{"v":1}},{"m":"rg","t":T,"fields":{"v":"s"}},{"m":"rg","t":T,"f":[1]}]))
c("row_tag_field_same",P([{"m":"rs","t":T,"fields":{"x":1},"tags":{"x":"a"}}])); c("row_same_col",P([{"m":"rt","t":T,"fields":{"x":1,"x_value":2},"tags":{"x":"a"}}])); c("row_time_field",P([{"m":"rt","t":T,"fields":{"time":1}},{"m":"rt","t":T,"fields":{"v":1}}])); c("row_time_field_generic",P([{"m":"rt","t":T,"fields":{"time":1.5}}],use_single_float=True))
c("row_tag_nonstr",P([{"m":"rn","t":T,"fields":{"v":1},"tags":{"x":5,"y":1.5,"z":True,"w":None,"a":[1,"b"],"m":{"k":1},"f":1e21}}]))
c("row_h_int",P({"m":"rh","t":T,"h":5,"fields":{"v":1}})); c("row_h_empty",P({"m":"rh2","t":T,"h":"","fields":{"v":1}})); c("row_h_float",P({"m":"rh3","t":T,"h":1.5,"fields":{"v":1}}))
c("row_fields_empty",P({"m":"re","t":T,"fields":{}})); c("row_null_field",P([{"m":"rnul","t":T,"fields":{"v":None}}]))
c("many_drops",P([{"m":f"d{i}","t":T,"fields":{"time":1}} for i in range(7)]+[{"m":"d9","t":T,"fields":{"v":1}}]))
c("cell_budget",P([{"m":"cb","t":T,"fields":{f"k{i}":1}} for i in range(2200)])); c("cell_budget_generic",P([{"m":"cb","t":T,"f":[1],"fields":{f"k{i}":1}} for i in range(2200)]))
c("text_after_binary1",P({"m":"tb","columns":{"time":[T],"b":[b"x"]}})); c("text_after_binary2",P({"m":"tb","columns":{"time":[T],"b":["x"]}}))
c("raw_too_big",b"\xdb"+struct.pack(">I",1100000)+b"a"*1100000); c("raw_exact_1mb",P({"m":"ex","columns":{"time":[T],"s":["x"*(1048576-200)]}}))
c("gzip_ok",gzip.compress(P(col(v=[1.5,2.5])),mtime=0)); c("gzip_multi",gzip.compress(P(col(v=[1.5,2.5]))[:10],mtime=0)+gzip.compress(P(col(v=[1.5,2.5]))[10:],mtime=0)); c("gzip_big",gzip.compress(big,mtime=0)); c("gzip_trunc",gzip.compress(P(col(v=[1.5,2.5])),mtime=0)[:-4]); c("gzip_hdr",b"\x1f\x8b\x00"); c("gzip_magic_only",b"\x1f\x8b"); g=bytearray(gzip.compress(P(col(v=[1.5,2.5])),mtime=0)); g[-6]^=1; c("gzip_crc",bytes(g)); c("gzip_trailing",gzip.compress(P(col(v=[1.5,2.5])),mtime=0)+b"xx"); g=bytearray(gzip.compress(P(col(v=[1.5,2.5])),mtime=0)); g[2]=9; c("gzip_method",bytes(g)); g=bytearray(gzip.compress(P(col(v=[1.5,2.5])),mtime=0)); g[10]=0x07; c("gzip_deflate_bad",bytes(g)); c("gzip_empty",gzip.compress(b"",mtime=0))
z=P(col(v=[1.5,2.5])); c("zstd_ok",zstd(z)); c("zstd_multi",zstd(z[:10])+zstd(z[10:])); c("zstd_big",zstd(big)); c("zstd_big_stream",subprocess.run("cat | zstd -q -c --no-content-size",shell=True,input=big,capture_output=True).stdout); c("zstd_trunc",zstd(z)[:-3]); c("zstd_magic",b"\x28\xb5\x2f\xfd"); g=bytearray(zstd(z)); g[-1]^=1; c("zstd_checksum",bytes(g)); c("zstd_trailing",zstd(z)+b"xx"); c("zstd_window64m",b"\x28\xb5\x2f\xfd\x00"+bytes([(26-10)<<3])+b"\x01\x00\x00"); c("zstd_window2m",b"\x28\xb5\x2f\xfd\x00"+bytes([(21-10)<<3])+b"\x01\x00\x00"); c("zstd_empty",zstd(b"")); c("zstd_badblock",b"\x28\xb5\x2f\xfd\x20\x05\x07\x00\x00"); c("zstd_reserved",b"\x28\xb5\x2f\xfd\x28\x05\x01\x00\x00")
ok=P(col(v=[1.5,2.5]))
c("db_bad",ok,**{"x-arc-database":"1bad"}); c("db_65",ok,**{"x-arc-database":"a"*65}); c("db_ok",ok,**{"x-arc-database":"mydb"}); c("db_bad_and_malformed",b"\xc1",**{"x-arc-database":"1bad"}); c("db_bad_and_drops",P([5]),**{"x-arc-database":"1bad"}); c("wait_bad",ok,**{"x-arc-wait":"yes"}); c("wait_off",ok,**{"x-arc-wait":"visible"}); c("ct_gzip_hdr",ok,**{"content-encoding":"gzip"})
def stats():
    h=http.client.HTTPConnection("127.0.0.1",PORT,timeout=30); h.request("GET","/api/v1/write/msgpack/stats"); r=h.getresponse(); return r.read()
res=[]; prev=json.loads(stats())["decoder"]
for name,body,h in C:
    try:
        k=http.client.HTTPConnection("127.0.0.1",PORT,timeout=60); k.request("POST","/api/v1/write/msgpack",body=body,headers=h); r=k.getresponse(); st=r.status; b=r.read(); hd={a.lower():v for a,v in r.getheaders() if a.lower() not in("date",)}
    except Exception as e: st=0;b=repr(e).encode();hd={}
    s=json.loads(stats())["decoder"]
    d="".join(x for x,y in (("T","typed_decode_hits"),("G","typed_decode_misses"),("E","total_errors")) if s[y]>prev[y]); n=s["total_decoded"]-prev["total_decoded"]; prev=s
    res.append(dict(name=name,request_b64=base64.b64encode(body).decode() if len(body)<4096 else None,req_len=len(body),headers=h,status=st,resp_headers=hd,body=b.decode("utf8","replace"),path=d,decoded=n))
    print(f"{name:26} {st} {d:3} n={n} {b.decode('utf8','replace')[:420]}")
json.dump(res,open(OUT,"w"),indent=1)
