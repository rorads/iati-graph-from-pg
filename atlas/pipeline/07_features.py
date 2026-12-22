"""Per-activity features for link prediction: text vectors, countries, sectors, dates, money in from each funder."""
import re, numpy as np, polars as pl
from common import connect, save, OUT
from model2vec import StaticModel
c = connect()
save(c, """
 with d as (select n._link_activity a, string_agg(distinct left(n.narrative,600), ' ') txt from description n group by 1),
 oi as (select _link_activity a, string_agg(distinct ref, ' ') ids from otheridentifier where ref is not null group by 1)
 select x.iatiidentifier id, any_value(left(coalesce(x.title_narrative,'') || ' . ' || coalesce(d.txt,''),1500)) txt, any_value(coalesce(oi.ids,'')) other_ids
 from activity x left join d on d.a=x._link left join oi on oi.a=x._link where x.iatiidentifier is not null group by 1""", "act_text")
save(c, """select iatiidentifier id, list(distinct code) cc from (select iatiidentifier, code from recipientcountry union select iatiidentifier, recipientcountry_code from t where recipientcountry_code is not null)
   where code is not null group by 1""", "act_cc")
save(c, """select iatiidentifier id, list(distinct left(code,3)) sec from sector where vocabulary is null or vocabulary in ('1','2') group by 1""", "act_sec")
# who does each activity name as its funder?
save(c, """select distinct id, key funder from (
   select p.iatiidentifier id, m.key from participatingorg p join org_map m on m.ref is not distinct from p.ref and m.nm is not distinct from p.narrative where role='1'
   union select t.iatiidentifier, m.key from t join org_map m on m.ref is not distinct from t.providerorg_ref and m.nm is not distinct from t.providerorg_narrative where transactiontype_code in ('1','11','13')) where key is not null and key<>'redacted'""", "act_funder")
save(c, """select t.iatiidentifier id, m.key funder, y, sum(value_usd) usd, list(distinct round(value_usd)) amts from t join org_map m on m.ref is not distinct from t.providerorg_ref and m.nm is not distinct from t.providerorg_narrative
   where transactiontype_code in ('1','11') and value_usd>0 and m.key is not null group by 1,2,3""", "money_in")
save(c, """select u id, rkey, y, sum(v) usd, list(distinct round(v)) amts from tx where v>0 and rkey is not null and rkey<>'redacted' group by 1,2,3""", "money_out")
t = c.sql("select id, txt from act_text order by id").pl()
m = StaticModel.from_pretrained("minishlab/potion-multilingual-128M")
V = m.encode(t["txt"].to_list(), batch_size=2048, show_progress_bar=False).astype(np.float32)
V /= np.linalg.norm(V, axis=1, keepdims=True) + 1e-9
np.save(OUT / "act_vec.npy", V); t.select("id").write_parquet(OUT / "act_vec_ids.parquet"); print(V.shape)
