"""Cases for golden_test.go: `cases.py SEED COUNT FILE [LONGEST]`. Each line is a question and its values in hex."""
import random,sys
random.seed(int(sys.argv[1])); n=int(sys.argv[2]); out=open(sys.argv[3],'w'); longest=int(sys.argv[4]) if len(sys.argv)>4 else 10**9
R=random
def h(b): return b.hex() if b else '-'
def w(k,*a):
    line=' '.join([k]+[h(x) for x in a])
    if len(line)<=longest: out.write(line+'\n')
def mut(b,p=.4,alpha=b'\r\n\t "\'-;=:,/\\*%\x00\xff\xc2\xa0azB019'):
    b=bytearray(b)
    while R.random()<p and b:
        i=R.randrange(len(b)+1); o=R.random()
        if o<.35: b[i:i+R.choice([1,1,2,5])]=b''
        elif o<.7: b[i:i]=bytes([R.choice(alpha)])
        elif o<.85 and i<len(b): b[i]=R.choice(alpha)
        elif o<.92: j=R.randrange(len(b)); b[i:i]=b[j:j+R.randrange(12)]
        else: b=b[:i]
    return bytes(b)
def multi():
    bd=R.choice([b'xyz',b'----WebKitFormBoundaryAbC',b'a b',b'x',b"b'c",b'xy'])
    q=b' ' in bd or R.random()<.3
    ct=R.choice([b'multipart/form-data; boundary=']*40+[b'Multipart/Form-Data;boundary =',b'multipart/form-data ; charset=utf-8; boundary=',b'multipart/mixed; boundary=',b"multipart/form-data; boundary*=utf-8''",b'multipart/form-data; boundary*0='])
    ct+=(b'"'+bd+b'"' if q else bd)+R.choice([b'']*30+[b';',b' ; ',b'; a=b',b'; boundary=xyz',b'; boundary*1=c',b"; boundary*1*=%41"])
    nl=R.choice([b'\r\n']*5+[b'\n'])
    parts=b''.join([])
    body=R.choice([b'']*20+[b'preamble'+nl,nl,b'x'*4095+b'\n',b'x'*4096+b'\n',b'x'*5000])
    for _ in range(R.choice([1,1,1,2,3])):
        name=R.choice([b'file']*8+[b'data',b'File',b''])
        fn=R.choice([b'; filename="a.csv"']*12+[b'',b'; filename=""',b"; filename*=utf-8''a%20b",b"; filename*=utf-8''",b'; filename="C:\\x\\a.csv"',b'; filename=a b',b'; FileName=x',b'; filename=x; filename=y',b'; filename="/"',b"; filename=k; filename*=latin1''z"])
        cd=R.choice([b'Content-Disposition: form-data; name="']*6+[b'content-disposition:form-data;name="',b'Content-Disposition: attachment; name="',b'Content-Disposition : form-data; name="'])+name+b'"'+fn
        hs=[cd]
        if R.random()<.5: hs.insert(R.randrange(2),R.choice([b'Content-Type: text/csv',b'X: a'+nl+b' folded',b'X:',b'Bad',b'Content-Transfer-Encoding: binary',b'a{b: c',b'X Y: z',b' lead: x',b'Content-Disposition: form-data; name="file"; filename="q"']))
        data=R.choice([b'time,v\n1,2\n',b'',nl,b'a'+nl+b'--'+bd+b'z'+nl,b'--'+bd+b'--',b'--'+bd+b'q',b'--'+bd,b'x'*R.choice([10,4000,9000]),b'\r',b'\r\n--',b'\r\r\n\r',b'--'])
        body+=b'--'+bd+R.choice([b'']*6+[b'  ',b'\t'])+nl+nl.join(hs)+nl+nl+data+nl
    body+=b'--'+bd+b'--'+R.choice([nl,b'',b' ',nl+b'epilogue'])
    if R.random()<.1: ct=mut(ct,.6)
    if R.random()<.3: body=mut(body,.5)
    if R.random()<.12: body=body[:R.randrange(len(body)+1)]
    if b'quoted' in body.lower(): return
    w('M',ct.replace(b'\n',b'').replace(b'\r',b''),body)
def csvc():
    c=R.choice([b',']*5+[b';',b'\t',b'|','é'.encode(),'→'.encode(),b' ',b'a'])
    toks=[c,c,c,b'"',b'"',b'""',b'\n',b'\n',b'\r\n',b'\r',b'a',b'1',b' ',b'\xc3',b'\xa9',b'\xff','é'.encode(),b'"'+c,b'"\n',b'x y',b'\n\n',c[:1]]
    w('C',c,b''.join(R.choice(toks) for _ in range(R.randrange(30))),b'1' if R.random()<.2 else b'0')
TS=[b'2023-11-14T22:13:20Z',b'2023-11-14T22:13:20.5Z',b'2023-11-14 22:13:21',b'2023-11-14 22:13:21.123456789',b'2023-11-14T22:13:21',b'2023-11-14',b'2024-02-29',b'2023-02-29',b'1900-02-29',b'2000-02-29T00:00:00+05:30',b'0000-01-01',b'9999-12-31T23:59:59.999999999Z',b'2023-11-14T5:04:05Z',b'2023-11-14 5:04:05',b'2023-11-14T22:13:20,5Z',b'2023-11-14T22:13:60Z',b'2023-11-14T24:00:00Z',b'2023-11-14T22:13:20-24:00',b'2023-11-14T22:13:20+25:00',b'2023-11-14T22:13:20+24:60',b'1969-12-31T23:59:59.9999995Z',b'2023-11-14  22:13:21',b'2023-11-14T22:13:20.Z',b'2023-04-31',b'2023-11-14t22:13:20z']
NUM=[b'1700000000',b'1700000000.5',b'-1',b'0',b'1e9',b'1.7e18',b'1700000000123',b'1700000000123456789',b'9999999999',b'10000000000',b'9999999999999',b'10000000000000',b'9999999999999999',b'10000000000000000',b'-9223372036854775808',b'9223372036854775807',b'9223372036854775808',b'NaN',b'inf',b'-Infinity',b'0x10p0',b'0x1',b'1_000',b'0x_1p4',b'+5',b'1e400',b'-1e400',b'1e-400',b'.5',b'5.',b'.',b'',b' 12 ',b'\xc2\xa012\xc2\xa0',b'1.5e10',b'0x1p2000',b'0x.8p1',b'1e',b'1e+',b'infinit',b'0b1',b'1.2.3']
def tim():
    s=R.choice(TS+NUM)
    if R.random()<.6: s=mut(s,.55,b'0123456789:-+.,TZ e_x\t')
    w('T',R.choice([b'']*4+[b'epoch_s',b'epoch_ms',b'epoch_us',b'epoch_ns',b'x"y']),s)
def hdr():
    N=[b'time',b'v',b'V',b'host',b'Host',b'HOST',b'a',b'A',b'',b'Time',b'_measurement',b'_database',b'ts',b'b\xff',b'n\x00l',b'x'*200,'é'.encode()*100,'É'.encode(),b'q"q',b'B\xff']
    w('H',R.choice([b'time',b'time',b'ts',b'Time',b'_measurement',b'zz',b'b\xff']),*[R.choice(N) for _ in range(R.randrange(1,6))])
def kin():
    base=R.choice([[b'1',b'0',b''],[b'1',b'2',b'-3'],[b'1.5',b'1',b''],[b'true',b'False',b'1',b''],NUM,[b'']])
    c=[R.choice(base) for _ in range(R.randrange(1,6))]
    if R.random()<.2: c[R.randrange(len(c))]=mut(R.choice(NUM),.5)
    w('K',*c)
for _ in range(n): R.choice([multi,multi,csvc,csvc,tim,tim,hdr,kin])()
