from pathlib import Path
import sys
if not __debug__:
    raise RuntimeError("Kontroller için Python'u -O olmadan çalıştırın.")
import pandas as pd,numpy as np,networkx as nx,json
p=Path(__file__).resolve().parent.parent
def read(name,folder='data/processed'):
    return pd.read_parquet(p/folder/(name+'.parquet'))
for file in ['04_spark_sql','05_graphframes']:
    book = p/'outputs'/'notebooks'/(file+'.ipynb')
    if not book.exists():
        book = p/'notebooks'/(file+'.ipynb')
    cells=[c for c in json.loads(book.read_text(encoding='utf8'))['cells'] if c['cell_type']=='code']
    assert all(c['execution_count'] and not any(o['output_type']=='error' for o in c['outputs']) for c in cells)
    print(file,len(cells))
f=pd.read_parquet(p/'data/processed/flights_clean.parquet',columns='ORIGIN DEST FL_DATE CANCELLED DIVERTED AIRLINE_CODE DOT_CODE CRS_DEP_HOUR ARR_DELAY DEP_DELAY'.split())
print('Başlangıç satırları ve iptal/yönlendirme dağılımı',len(f),f.groupby(['CANCELLED','DIVERTED']).size())
f=f[(f.CANCELLED==0)&(f.DIVERTED==0)&f.ORIGIN.str.strip().ne('')&f.DEST.str.strip().ne('')].copy()
f['day_no']=pd.to_datetime(f.FL_DATE).dt.day_of_week+1
f['hr']=f.CRS_DEP_HOUR
f['late']=f.ARR_DELAY.clip(lower=0)
f['dep']=f.DEP_DELAY.clip(lower=0)
print('Uçuş, başlangıç, bitiş, toplam varış gecikmesi, ölçüm, ortalama, sapma, 15 dk üzeri sayı ve oran, kalkış ortalaması')
print(len(f),f.FL_DATE.min(),f.FL_DATE.max(),f.late.sum(),f.late.count(),f.late.mean(),f.ARR_DELAY.mean(),(f.ARR_DELAY>15).sum(),(f.ARR_DELAY>15).sum()/f.late.count(),f.dep.mean())
def check(name,ref,keys,folder='04'):
    a=read(name,'outputs/'+folder).set_index(keys).sort_index()
    if 'delay_pct' in a: a['delay_pct']=a.delay_pct.astype(float)
    b=ref.set_index(keys).sort_index()
    assert a.index.is_unique and b.index.is_unique and set(a)==set(b)
    pd.testing.assert_frame_equal(a,b[a.columns],check_dtype=False,check_exact=False,rtol=0,atol=1e-8,check_index_type=False)
    print(name,len(b),'OK')
ap=read('airports').set_index('IATA_CODE').AIRPORT_NAME
airlines = read('airlines')
assert airlines.OF_ID.notna().all() and not airlines.duplicated(['AIRLINE_CODE','DOT_CODE']).any()
ml = pd.read_parquet(p/'data/processed/flights_ml.parquet',columns=['ARR_DELAY','IS_DELAYED'])
assert ml.ARR_DELAY.notna().all() and ml.IS_DELAYED.eq(ml.ARR_DELAY.gt(15)).all()
print('ML', len(ml), 'pozitif', ml.IS_DELAYED.sum(), 'tam 15', ml.ARR_DELAY.eq(15).sum())
assert ap.index.is_unique
r=f.groupby(['ORIGIN','DEST']).agg(flight_count=('late','size'),measured=('late','count'),mean_offset=('ARR_DELAY','mean'),mean_delay=('late','mean')).reset_index().rename(columns={'ORIGIN':'src','DEST':'dst'})
r['delay_pct']=100*f.assign(delayed=f.ARR_DELAY>15).groupby(['ORIGIN','DEST']).delayed.sum().values/r.measured
r['origin_name']=r.src.map(ap)
r['dest_name']=r.dst.map(ap)
check('routes',r,['src','dst'])
print(r[r.measured>=100].nlargest(10,'mean_delay')[['src','dst','measured','mean_delay','delay_pct']],(r.measured>=100).sum())
t=pd.concat([f.ORIGIN.value_counts().rename('departures'),f.DEST.value_counts().rename('arrivals')],axis=1).fillna(0)
t['movements']=t.departures+t.arrivals
t['name']=t.index.map(ap)
t=t.rename_axis('id').reset_index()
print(t[t.name.isna()])
check('traffic',t,'id')
for name,keys in [('daily',['day_no']),('hourly',['hr']),('time_stats',['day_no','hr'])]:
    s=f.groupby(keys).dep.agg(measured='count',mean_dep_delay='mean').reset_index()
    check(name,s,keys)
    print(s if name=='daily' else s.nlargest(3,'mean_dep_delay'),s.nsmallest(1,'mean_dep_delay'))
keys=['AIRLINE_CODE','DOT_CODE']
c=f.groupby(keys).late.agg(flight_count='size',measured='count',mean_delay='mean').reset_index().merge(read('airlines')[['AIRLINE_CODE','DOT_CODE','AIRLINE']],on=keys,how='left',validate='1:1').rename(columns={'AIRLINE':'carrier_name'})
check('carriers',c,keys)
G=nx.from_pandas_edgelist(r,'src','dst',create_using=nx.DiGraph)
print('density',nx.density(G),'strong',nx.is_strongly_connected(G))
h=t.copy()
for key,d in [('inDegree',G.in_degree),('outDegree',G.out_degree),('degree',G.degree)]:
    h[key]=h.id.map(dict(d))
a=nx.to_numpy_array(G,nodelist=h.id.tolist(),weight=None)
x=np.ones(len(h))/len(h)
for i in range(20): x=.15/len(h)+.85*(x/a.sum(1))@a
h['pagerank']=x
for key in ['degree','movements','pagerank']: h[key+'_rank']=h[key].rank(method='min',ascending=False)
print('PR error',max(abs(read('hubs','outputs/05').set_index('id').loc[h.id].pagerank.values-x)))
check('hubs',h,'id','05')
print(h.nlargest(10,'pagerank').drop(columns='name').to_string(index=False))
d=dict(nx.single_target_shortest_path_length(G,'ATL'))
z=pd.DataFrame({'src':list(d),'dst':'ATL','legs':list(d.values())})
z['transfers']=(z.legs-1).clip(lower=0)
check('shortest_paths',z,'src','05')
print(z.legs.value_counts())
route=min(nx.all_shortest_paths(G,'GST','ATL'))
q=pd.DataFrame({'src':route[:-1],'dst':route[1:],'step':range(1,len(route))}).merge(r[['src','dst','flight_count','mean_delay']])
check('example_route',q,'step','05')
print(q)
print('9/9 tablo doğrulandı.')
