-- 新客首帧排查 | DuckDB 2.0.1 | 从脚本所在目录执行，覆盖 result 内同名报表
-- ===== A. 替换区。所有时间按 UTC，默认读取脱敏 CSV，亦可改 FROM 为真实表 =====
CREATE OR REPLACE TEMP TABLE cfg AS SELECT
 timestamp '2026-12-28 01:00:00' AS t0, timestamp '2026-12-28 01:15:00' AS t1,
 timestamp '2026-12-28 01:18:00' AS asof_ts, -- 实时可改为 timezone('UTC',now())
 30000 AS horizon,120 AS grace_sec,30 AS min_n;
-- 匿名新客标识 uid 必须跨事件稳定。入口表已限定投放新客首次启动，保留无事件者。
CREATE OR REPLACE TEMP VIEW src_open AS
 SELECT uid,trace_id,opened_at::timestamp AS opened_at,platform,version,channel,network,tier,campaign,target_id
 FROM read_csv('input/opens.csv',all_varchar=true);
-- ms 为相对启动零点的单调时钟毫秒，event_id 重发不变。node 名称在 B 区。
CREATE OR REPLACE TEMP VIEW src_event AS
 SELECT trace_id,event_id,node,phase,ms::bigint AS ms,coalesce(attempt::int,1) AS attempt,
 error_code,request_id,drama_id,received_at::timestamp AS received_at
 FROM read_csv('input/events.csv',all_varchar=true);
-- 可选。没有对应数据时用空视图，切勿带入样例。
CREATE OR REPLACE TEMP VIEW src_remote AS
 SELECT request_id,http_status::int AS http_status,remote_ms::bigint AS remote_ms
 FROM read_csv('input/remote.csv',all_varchar=true);
-- SELECT NULL::varchar request_id,NULL::int http_status,NULL::bigint remote_ms WHERE false;
CREATE OR REPLACE TEMP VIEW src_ads AS
 SELECT click_id,clicked_at::timestamp AS clicked_at,download_at::timestamp AS download_at,
 installed_at::timestamp AS installed_at,first_open_at::timestamp AS first_open_at
 FROM read_csv('input/ads.csv',all_varchar=true);
-- SELECT NULL::varchar click_id,NULL::timestamp clicked_at,NULL::timestamp download_at,
-- NULL::timestamp installed_at,NULL::timestamp first_open_at WHERE false;

-- ===== B. 顺序里程碑和技术节点字典。按真实路径调整，序号连续，第一步固定入口 =====
CREATE OR REPLACE TEMP TABLE steps AS SELECT * FROM (VALUES
 (1,'open','进入 APP'),(2,'base','基础初始化完成'),(3,'ready','核心初始化完成'),
 (4,'page','短剧页可见'),(5,'play','发起正片播放'),(6,'frame','任意正片首帧可见'),
 (7,'target','首个可见正片命中投放剧')
) s(k,node,label);
CREATE OR REPLACE TEMP TABLE dict AS SELECT * FROM (VALUES
 (1,'base','基础初始化','客户端'),(2,'db','数据库与缓存','客户端'),
 (3,'privacy','隐私交互','用户交互'),(4,'sdk','三方 SDK 初始化','SDK'),
 (5,'attr_init','归因初始化','SDK'),(6,'attr_wait','归因回调等待','SDK'),
 (7,'config','远程配置','API'),(8,'auth','匿名登录','API'),
 (9,'ready','核心初始化整体','汇总'),(10,'resolve','解析目标剧','客户端'),
 (11,'route','路由跳转','客户端'),(12,'page','页面创建到可见','客户端'),
 (13,'feed','剧集详情请求','API'),(14,'parse','剧集解析','客户端'),
 (15,'url','播放鉴权及取址','API'),(16,'player','播放器初始化','播放器'),
 (17,'bind','绑定播放源','客户端'),(18,'play','触发播放','客户端'),
 (19,'manifest','清单请求','CDN'),(20,'byte','首分片请求到首字节','CDN'),
 (21,'buffer','首字节到可解码','混合'),(22,'decode','解码','播放器'),
 (23,'render','解码到实际显示','播放器')
) t(id,node,label,domain);

-- ===== C. 入口及事件。等长窗口与昨日同期。拒绝不成熟窗口和重复主键 =====
SELECT CASE WHEN t1<=t0 OR t1-t0>interval '1 day' OR horizon<=0 OR grace_sec<0
 OR t1+(horizon+grace_sec*1000)*interval '1 millisecond'>asof_ts
 THEN error('窗口无效或尚未成熟，请调整 cfg') ELSE 'OK' END FROM cfg;
CREATE OR REPLACE TEMP TABLE cohort AS
 SELECT o.*,w.period,horizon,opened_at+(horizon+grace_sec*1000)*interval '1 millisecond' cutoff
 FROM src_open o CROSS JOIN cfg CROSS JOIN (VALUES ('当前',0),('昨日',1)) w(period,d)
 WHERE opened_at>=t0-d*interval '1 day' AND opened_at<t1-d*interval '1 day';
SELECT CASE WHEN count(*)<>count(DISTINCT uid) OR count(*)<>count(DISTINCT trace_id)
 THEN error('uid 或 trace_id 为空或重复，请先确定新客唯一首次启动') ELSE 'OK' END FROM cohort;
SELECT CASE WHEN count(*)<>count(DISTINCT request_id) THEN error('对端请求 ID 不唯一') ELSE 'OK' END FROM src_remote;
CREATE OR REPLACE TEMP TABLE ev AS
 SELECT e.*,c.period,c.horizon FROM src_event e JOIN cohort c USING(trace_id)
 WHERE e.received_at<=c.cutoff AND ms>=0 AND event_id IS NOT NULL
 QUALIFY row_number() OVER(PARTITION BY trace_id,event_id ORDER BY received_at)=1;
CREATE OR REPLACE TEMP TABLE obs AS SELECT * FROM ev WHERE ms<=horizon;

-- 选择第一次可见正片，后续换剧不能覆盖首播错剧。缺失任一 ID 记不可核验。
CREATE OR REPLACE TEMP TABLE frames AS
 SELECT trace_id,ms AS frame_ms,drama_id FROM ev WHERE node='frame' AND phase='ok'
 QUALIFY row_number() OVER(PARTITION BY trace_id ORDER BY ms,event_id)=1;
CREATE OR REPLACE TEMP TABLE marks AS
 SELECT trace_id,node,ms FROM obs WHERE phase='ok' AND node NOT IN ('open','frame','target')
 UNION ALL SELECT trace_id,'frame',frame_ms FROM frames JOIN cohort USING(trace_id) WHERE frame_ms<=horizon
 UNION ALL SELECT trace_id,'target',frame_ms FROM frames JOIN cohort USING(trace_id)
 WHERE frame_ms<=horizon AND target_id=drama_id;
CREATE OR REPLACE TEMP TABLE path AS
 WITH RECURSIVE p(trace_id,k,ts) AS (
 SELECT trace_id,1,0::bigint FROM cohort
 UNION ALL
 SELECT p.trace_id,s.k,min(m.ms) FROM p JOIN steps s ON s.k=p.k+1
 JOIN marks m ON m.trace_id=p.trace_id AND m.node=s.node AND m.ms>=p.ts
 GROUP BY 1,2
 ) SELECT * FROM p;

-- 每次尝试独立配对，失败后成功不重复计入失败。默认同节点串行重试。
CREATE OR REPLACE TEMP TABLE tries AS
 SELECT trace_id,node,attempt,min(ms) FILTER(phase='start') b,
 min(ms) FILTER(phase IN ('ok','fail')) e,max(phase) FILTER(phase IN ('ok','fail')) outcome,
 max(error_code) error_code,max(request_id) request_id,
 count(*) FILTER(phase='start')=1 AND count(*) FILTER(phase IN ('ok','fail'))=1 AND e>=b AS valid
 FROM obs JOIN dict USING(node) GROUP BY 1,2,3;
CREATE OR REPLACE TEMP TABLE spans AS
 WITH a AS (SELECT *,min(attempt) FILTER(outcome='ok') OVER(PARTITION BY trace_id,node) win FROM tries)
 SELECT trace_id,node,min(b) b,max(e) e,count(*) attempts,
 count(*) FILTER(NOT coalesce(valid,false)) broken,
 max(e) FILTER(attempt=win) ok_ms,
 CASE WHEN broken=0 AND ok_ms>=min(b) THEN ok_ms-min(b) END cost,
 arg_max(error_code,attempt) err,arg_max(request_id,attempt) req
 FROM a WHERE win IS NULL OR attempt<=win GROUP BY 1,2;

-- ===== D. 每人只落入一个首个未通过环节。保留原始证据，分类不等于责任 =====
CREATE OR REPLACE TEMP TABLE last_step AS
 SELECT c.*,p.k,p.ts,f.frame_ms,f.drama_id FROM cohort c JOIN path p USING(trace_id)
 LEFT JOIN frames f USING(trace_id) QUALIFY row_number() OVER(PARTITION BY c.trace_id ORDER BY k DESC)=1;
CREATE OR REPLACE TEMP TABLE cases AS
 WITH signals AS (
 SELECT l.trace_id,
 min(ms) FILTER(o.node='crash') crash_ms,min(ms) FILTER(o.node='anr') anr_ms,
 min(ms) FILTER(o.node='kill') kill_ms,min(ms) FILTER(o.node='reject') reject_ms,
 min(ms) FILTER(o.node IN ('back','close')) exit_ms,
 max(ms) FILTER(o.node='background') bg_ms,max(ms) FILTER(o.node='resume') resume_ms
 FROM last_step l LEFT JOIN obs o ON o.trace_id=l.trace_id AND o.ms>=l.ts GROUP BY 1
 ), failed AS (
 SELECT l.trace_id,a.node AS fail_node,a.e AS fail_ms,a.err,a.req,r.http_status,r.remote_ms
 FROM last_step l JOIN spans a USING(trace_id) LEFT JOIN src_remote r ON a.req=r.request_id
 WHERE a.ok_ms IS NULL AND a.e>=l.ts AND a.broken=0
 QUALIFY row_number() OVER(PARTITION BY l.trace_id ORDER BY a.e DESC,a.node)=1
 ), gaps AS (
 SELECT DISTINCT l.trace_id FROM last_step l JOIN marks m USING(trace_id) JOIN steps s ON m.node=s.node
 WHERE s.k>l.k
 )
 SELECT l.*,s.* EXCLUDE(trace_id),f.* EXCLUDE(trace_id),g.trace_id IS NOT NULL AS tracking_gap,
 CASE WHEN k=7 THEN '命中目标剧'
 WHEN k=6 AND (target_id IS NULL OR drama_id IS NULL) THEN '剧集 ID 缺失'
 WHEN k=6 THEN '首播错剧'
 WHEN tracking_gap THEN '顺序异常或漏报'
 WHEN crash_ms IS NOT NULL THEN 'Crash'
 WHEN kill_ms IS NOT NULL THEN '系统终止'
 WHEN anr_ms IS NOT NULL THEN 'ANR'
 WHEN reject_ms IS NOT NULL THEN '拒绝协议'
 WHEN http_status>=500 THEN '对端记录 5xx'
 WHEN err='TIMEOUT' THEN '请求超时'
 WHEN fail_ms IS NOT NULL THEN '节点失败'
 WHEN exit_ms IS NOT NULL THEN '返回或关闭'
 WHEN bg_ms>coalesce(resume_ms,-1) THEN '退后台未返回'
 WHEN frame_ms>horizon THEN '晚到首帧'
 ELSE '证据不足' END reason
 FROM last_step l JOIN signals s USING(trace_id) LEFT JOIN failed f USING(trace_id) LEFT JOIN gaps g USING(trace_id);

-- ===== E. 报表 =====
CREATE OR REPLACE TEMP TABLE funnel AS
 WITH counts AS (
 SELECT w.period,s.k,s.label,count(c.trace_id) FILTER(c.k>=s.k) uv,
 count(c.trace_id) FILTER(c.k=s.k-1 AND c.tracking_gap) AS gap_uv,
 count(c.trace_id) total
 FROM (VALUES ('当前'),('昨日')) w(period) CROSS JOIN steps s LEFT JOIN cases c ON c.period=w.period GROUP BY 1,2,3
 ), x AS (SELECT *,lag(uv) OVER(PARTITION BY period ORDER BY k) prev FROM counts)
 SELECT period,k,label,uv,prev-uv lost,gap_uv,round((prev-uv)*100.0/nullif(prev,0),2) loss_pct,
 round(uv*100.0/nullif(total,0),2) cumulative_pct FROM x;

CREATE OR REPLACE TEMP TABLE losses AS
 SELECT period,n.k,n.label AS missed_step,reason,fail_node,err,count(*) uv,
 round(100.0*count(*)/sum(count(*)) OVER(PARTITION BY period,n.k),2) pct
 FROM cases c JOIN steps n ON n.k=c.k+1 GROUP BY 1,2,3,4,5,6;

CREATE OR REPLACE TEMP TABLE perf AS
 WITH base AS (
 SELECT c.period,d.id,d.label,d.domain,count(*) total,count(a.node) reached,
 count(a.ok_ms) succeeded,count(a.cost) valid_n,count(*) FILTER(a.broken>0) incomplete,
 count(*) FILTER(a.attempts>1) retry_uv,avg(cost) avg_ms,quantile_cont(cost,.5) p50,
 quantile_cont(cost,.95) p95,quantile_cont(cost,.99) p99
 FROM cohort c CROSS JOIN dict d LEFT JOIN spans a ON c.trace_id=a.trace_id AND d.node=a.node GROUP BY 1,2,3,4
 UNION ALL
 SELECT period,0,'启动到任意正片首帧','汇总',count(*),count(*),count(t),count(t),0,0,
 avg(t),quantile_cont(t,.5),quantile_cont(t,.95),quantile_cont(t,.99)
 FROM (SELECT *,CASE WHEN frame_ms<=horizon THEN frame_ms END t FROM cases) GROUP BY period
 )
 SELECT *,round(100.0*succeeded/nullif(reached,0),2) success_pct,
 round(100.0*reached/total,2) coverage_pct FROM base;

CREATE OR REPLACE TEMP TABLE compare AS
 SELECT a.*,b.reached yesterday_n,b.success_pct yesterday_pct,b.p95 yesterday_p95,
 round(a.success_pct-b.success_pct,2) delta_pp,round(a.p95-b.p95,1) delta_ms,
 CASE WHEN b.total IS NULL THEN '无昨日基线'
 WHEN least(a.total,b.total)<min_n THEN '样本少'
 WHEN a.coverage_pct-b.coverage_pct<=-5 THEN '到达率下降'
 WHEN least(a.reached,b.reached)<min_n THEN '到达样本少'
 WHEN delta_pp<=-2 THEN '成功率下降'
 WHEN least(a.valid_n,b.valid_n)<min_n THEN '耗时样本少'
 WHEN delta_ms>=100 AND a.p95>=b.p95*1.3 THEN '耗时上升'
 ELSE '未触发' END signal
 FROM perf a CROSS JOIN cfg LEFT JOIN perf b ON b.id=a.id AND b.period='昨日' WHERE a.period='当前';

-- 等待区间以通过上一步为起点。只计算明确返回/关闭或截至窗口未恢复的后台信号。
-- 漏报、无信号样本不推测停留时间。竞争事件按首个观察到的时间截断。
CREATE OR REPLACE TEMP TABLE waiting AS
 WITH timelines AS (
 SELECT c.period,p.trace_id,p.k+1 k,p.ts,
 least(c.exit_ms,CASE WHEN bg_ms>coalesce(resume_ms,-1) THEN bg_ms END) leave_at,
 least(crash_ms,kill_ms,reject_ms,CASE WHEN frame_ms>horizon THEN horizon END) stop_at,q.ts next_at,c.k last_k
 FROM path p JOIN cases c USING(trace_id) LEFT JOIN path q ON q.trace_id=p.trace_id AND q.k=p.k+1
 WHERE p.k<6 AND (p.k<c.k OR NOT tracking_gap)
 ), times AS (
 SELECT *,coalesce(next_at,least(leave_at,stop_at))-ts duration,
 next_at IS NULL AND leave_at IS NOT NULL AND (stop_at IS NULL OR leave_at<stop_at) AS left_flag FROM timelines
 ), bands AS (SELECT * FROM (VALUES (0,1000),(1000,2000),(2000,3000),(3000,5000),(5000,10000),(10000,2147483647)) t(lo,hi))
 SELECT period,k,label,lo AS from_ms,least(hi,horizon+1) AS to_exclusive_ms,
 count(*) FILTER(duration>=lo) risk_observed,
 count(*) FILTER(duration>=lo AND duration<hi AND left_flag) leave_uv,
 round(100.0*leave_uv/nullif(risk_observed,0),2) leave_pct,
 count(*) FILTER(duration IS NULL) excluded_unknown
 FROM times JOIN steps USING(k) CROSS JOIN bands CROSS JOIN cfg WHERE lo<=horizon GROUP BY 1,2,3,4,5;

CREATE OR REPLACE TEMP TABLE dimensions AS
 SELECT period,platform,version,channel,network,tier,campaign,count(*) starts,
 count(*) FILTER(k>=3) ready_uv,count(*) FILTER(k>=4) page_uv,
 count(*) FILTER(frame_ms<=horizon) observed_frame_uv,count(*) FILTER(k>=6) strict_frame_uv,
 count(*) FILTER(k=7) target_uv,count(*) FILTER(reason='首播错剧') mismatch_uv,
 count(*) FILTER(tracking_gap) gap_uv,round(100.0*target_uv/starts,2) target_pct
 FROM cases GROUP BY 1,2,3,4,5,6,7;

-- 上游单独按点击时间、24 小时成熟期统计，非启动人群。缺失下载事件不可解释为没下载。
SELECT CASE WHEN count(*)<>count(DISTINCT click_id) THEN error('点击 ID 不唯一') ELSE 'OK' END FROM src_ads;
CREATE OR REPLACE TEMP TABLE ads AS
 WITH a AS (
 SELECT *,clicked_at+interval '24 hours' limit_ts FROM src_ads CROSS JOIN cfg
 WHERE clicked_at>=t0-interval '1 day' AND clicked_at<t1-interval '1 day'
 AND clicked_at+interval '24 hours'<=asof_ts
 ), flags AS (
 SELECT *,download_at BETWEEN clicked_at AND limit_ts dl,installed_at BETWEEN download_at AND limit_ts inst,
 first_open_at BETWEEN installed_at AND limit_ts activated FROM a)
 SELECT count(*) clicks,count(*) FILTER(dl) downloads,count(*) FILTER(dl AND inst) installs,
 count(*) FILTER(dl AND inst AND activated) opened,clicks-downloads no_download_record,
 downloads-installs no_install_record,installs-opened no_open_record FROM flags;

-- 对账：漏斗总损失 = 未命中人数 = 原因合计
SELECT CASE WHEN EXISTS(SELECT 1 FROM funnel f WHERE f.k>1 AND f.lost<>
 (SELECT coalesce(sum(uv),0) FROM losses l WHERE l.period=f.period AND l.k=f.k))
 THEN error('流失人数不平') ELSE 'OK' END;
CREATE OR REPLACE TEMP TABLE overview AS
 WITH by_reason AS (
 SELECT k,reason,sum(uv) n FROM losses WHERE period='当前' GROUP BY 1,2
 ), why AS (
 SELECT k,string_agg(reason||' '||n,'、' ORDER BY n DESC,reason) reasons FROM by_reason GROUP BY 1
 ), durations AS (
 SELECT p.k,round(quantile_cont(p.ts-q.ts,.5),1) p50,round(quantile_cont(p.ts-q.ts,.95),1) p95
 FROM path p JOIN path q ON q.trace_id=p.trace_id AND q.k=p.k-1 JOIN cohort c ON c.trace_id=p.trace_id
 WHERE c.period='当前' AND p.k<7 GROUP BY 1
 )
 SELECT a.k AS "序号",a.label AS "环节",a.uv AS "剩余人数",a.lost AS "未通过人数",a.gap_uv AS "其中顺序或漏报异常",
 a.loss_pct AS "环节流失率%",a.cumulative_pct AS "累计转化率%",b.cumulative_pct AS "昨日累计转化率%",
 d.p50 AS "通过者分段P50毫秒",d.p95 AS "通过者分段P95毫秒",w.reasons AS "未通过者主要证据及人数"
 FROM funnel a JOIN funnel b USING(k) LEFT JOIN why w USING(k) LEFT JOIN durations d USING(k)
 WHERE a.period='当前' AND b.period='昨日' ORDER BY a.k;
-- ===== F. 导出。只在受控环境保留明细。 =====
COPY (SELECT * FROM funnel ORDER BY period DESC,k) TO 'result/01_funnel.csv' (HEADER);
COPY (SELECT * FROM losses ORDER BY period DESC,k,uv DESC,reason) TO 'result/02_loss.csv' (HEADER);
COPY (SELECT * FROM compare ORDER BY id) TO 'result/03_perf.csv' (HEADER);
COPY (SELECT * FROM waiting ORDER BY period DESC,k,from_ms) TO 'result/04_wait.csv' (HEADER);
COPY (SELECT * FROM dimensions ORDER BY period DESC,starts DESC) TO 'result/05_segments.csv' (HEADER);
COPY (SELECT * FROM cases WHERE period='当前' AND k<7 ORDER BY k,trace_id) TO 'result/06_cases.csv' (HEADER);
COPY (SELECT a.*,r.http_status,r.remote_ms FROM tries a JOIN cohort c USING(trace_id)
 LEFT JOIN src_remote r USING(request_id) WHERE c.period='当前' AND a.request_id IS NOT NULL ORDER BY trace_id,b)
 TO 'result/07_requests.csv' (HEADER);
COPY ads TO 'result/08_ads.csv' (HEADER);
COPY overview TO 'result/00_overview.csv' (HEADER);
SELECT * FROM overview ORDER BY 1;
