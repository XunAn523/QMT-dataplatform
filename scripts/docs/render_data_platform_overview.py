from pathlib import Path
import math
from PIL import Image,ImageDraw,ImageFont

root=Path(__file__).resolve().parents[2]/'docs/overview/images'
root.mkdir(parents=True,exist_ok=True)
fonts=[('C:/Windows/Fonts/msyh.ttc','C:/Windows/Fonts/msyhbd.ttc'),
       ('/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc','/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc'),
       ('/usr/share/fonts/truetype/wqy/wqy-microhei.ttc','/usr/share/fonts/truetype/wqy/wqy-microhei.ttc')]
regular,bold=next(((a,b if Path(b).is_file() else a) for a,b in fonts if Path(a).is_file()),(None,None))
if regular is None:raise SystemExit('A Chinese font is required in the documentation environment')
INK='#18283B';MUTED='#52677B';BLUE='#2668AA';GREEN='#23785B';LINE='#7790A5'

class Figure:
    def __init__(self,height,title,subtitle):
        self.image=Image.new('RGB',(1800,height),'white');self.d=ImageDraw.Draw(self.image)
        self.text((55,35),title,47,True)
        self.text((57,103),subtitle,25,color=MUTED)
    def text(self,xy,value,size=27,bolded=False,color=INK):
        font=ImageFont.truetype(bold if bolded else regular,size)
        self.d.text(xy,value,font=font,fill=color)
    def section(self,y,title,color=BLUE):
        self.d.rounded_rectangle((50,y+4,58,y+40),radius=3,fill=color)
        self.text((75,y),title,30,True,color)
    def box(self,rect,title,lines=(),color=BLUE):
        x1,y1,x2,y2=rect
        fill='#EEF5FC' if color==BLUE else '#EDF7F2'
        self.d.rounded_rectangle(rect,radius=16,fill=fill,outline=color,width=2)
        self.text((x1+22,y1+18),title,29,True,color)
        y=y1+67
        for line in lines:
            size=25
            while self.d.textbbox((0,0),line,font=ImageFont.truetype(regular,size))[2]>x2-x1-44:
                size-=1
            assert size>=20,(title,line)
            self.text((x1+22,y),line,size);y+=35
        assert y<=y2+5,(title,y,y2)
    def arrow(self,points,label=None,color=LINE):
        self.d.line(points,fill=color,width=4,joint='curve')
        (x0,y0),(x1,y1)=points[-2:];angle=math.atan2(y1-y0,x1-x0)
        head=[(x1,y1),(x1-14*math.cos(angle-.45),y1-14*math.sin(angle-.45)),
              (x1-14*math.cos(angle+.45),y1-14*math.sin(angle+.45))]
        self.d.polygon(head,fill=color)
        if label:
            x,y=label[0];text=label[1];f=ImageFont.truetype(regular,22)
            box=self.d.textbbox((x,y),text,font=f)
            self.d.rectangle((box[0]-4,box[1]-3,box[2]+4,box[3]+3),fill='white')
            self.text((x,y),text,22,color=MUTED)
    def save(self,name):
        self.image.save(root/name,optimize=True)

f=Figure(1230,'数据中台整体架构','统一 dev 代码基准 · 历史与实时分别运行、分别存储、分别发布')
f.section(155,'历史数据域')
f.box((50,210,400,385),'历史数据源',('TDX / QMT 已收盘行情','证券资料、权息、财务','账户历史委托与成交'))
f.box((490,210,840,385),'独立采集与交付',('Windows 行情 / Delivery','Linux 资料、权息、财务','独立任务、交付与回执'))
f.box((930,210,1280,385),'Linux 接收与入库',('校验、去重、幂等发布','逐证券／周期核对','ACK、审核与补采回执'))
f.box((1370,210,1740,385),'历史持久存储',('ClickHouse：行情、资料','PostgreSQL：交易记录','正式数据不按实时日清'))
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,295),(b,295)])
f.box((930,440,1280,585),'历史只读读取',('8087 K线 / 8086 交易记录','Hikyuu 客户端 / SQL'))
f.box((490,440,840,585),'研究、策略与数据消费',('分页查询、已发布导出','采集状态与数据覆盖分开'))
f.arrow([(1555,385),(1555,500),(1280,500)],((1390,464),'只读'))
f.arrow([(930,500),(840,500)])
f.section(615,'实时数据域',GREEN)
f.box((50,785,400,975),'既有 QMT 上游',('同账号、同 datacenter','唯一 source / SDK','L1 与 L2 既有订阅'),GREEN)
f.box((490,785,840,975),'原始事实 IPC',('四路原始回调 / ZMQ','既有内部八网关保留','共享上游不随功能切换'),GREEN)
f.box((930,680,1280,850),'原始对外出口',('26001：L1 原始行情','26002：L2 原始三路','独立最新值池与发送'),GREEN)
f.box((1370,680,1740,850),'实时消费者',('长连接 + URL 指定标的','一连接可订阅多股票','按接口合同接收最新值'),GREEN)
f.box((930,950,1280,1120),'独立功能进程',('L1：分钟线流水线','L2：十档 Book 拟合','专用有界队列与异步I/O'),GREEN)
f.box((1370,950,1740,1120),'功能对外出口',('26011：L1 / Bar / 恢复','26022：L2 Book','独立池、进程与连接额度'),GREEN)
f.arrow([(400,880),(490,880)])
f.arrow([(840,880),(885,880),(885,765),(930,765)])
f.arrow([(840,880),(885,880),(885,1035),(930,1035)])
f.arrow([(1280,765),(1370,765)])
f.arrow([(1280,1035),(1370,1035)])
f.arrow([(1555,950),(1555,850)])
f.text((55,1170),'边界：四个出口进程与下游队列独立；QMT 上游、主机及基础资源仍是共享故障域。',25,color=MUTED)
f.save('data-platform-architecture.png')

f=Figure(1665,'实时行情数据流转','原始输出与派生业务并行消费既有事实；不经 Bar 或 Book 队列转发原始行情')
f.section(157,'原始 L1 最新值直通',GREEN)
xs=[50,490,930,1370]
for x,title,lines in zip(xs,('L1 原始回调','原始事实 IPC','26001 L1 原始出口','消费者长连接'),
    (('既有唯一 source',),('保留来源字段与时间',),('/ws/poller/l1/quote','兼容别名 /ws/quote'),('一连接可指定多个股票','消息按 l1_tick 识别'))):
    f.box((x,215,x+350,370),title,lines,GREEN)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,292),(b,292)])
f.section(407,'原始 L2 三路最新值直通',GREEN)
for x,title,lines in zip(xs,('L2 原始三路回调','原始事实 IPC','26002 L2 原始出口','消费者长连接'),
    (('quote / order / transaction',),('每股票、每 feed 保留最新',),('/ws/poller/l2/quote','/order 与 /transaction'),('三个路由共用连接额度','原始字段不作单位转换'))):
    f.box((x,465,x+350,620),title,lines,GREEN)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,542),(b,542)])
f.section(657,'L1 功能流水线：仅由 L1 聚合分钟线')
for x,title,lines in zip(xs,('L1 功能进程','分钟线拟合与封口','26011 L1 功能出口','消费者'),
    (('有界接收 / 独立Bar工作线程','最新两分钟专用 WAL','无快照分钟按已约定持平'),
     ('1m、5m、15m、30m、60m','应到期窗口只推送一次','历史已提交1m + 本分钟'),
     ('Bar WS / 最新行情 HTTP','当日分钟线恢复','不依赖 L2 逐笔拟合'),
     ('接收封口Bar','保留来源与质量标记','按源时间与接收时间判新鲜'))):
    f.box((x,715,x+350,915),title,lines)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,815),(b,815)])
f.box((490,1010,840,1190),'ClickHouse 实时表',('已提交1m供高周期与恢复','推送后提交 / 有界重试','与历史 Hikyuu 表分开'))
f.arrow([(665,915),(665,1010)],((683,945),'先推送再提交'))
f.arrow([(490,1085),(445,1085),(445,880),(490,880)],((250,970),'已提交历史1m'))
f.arrow([(840,1090),(1105,1090),(1105,915)],((880,1103),'当日恢复读取'))
f.section(1215,'L2 功能流水线：最新十档 Book')
for x,title,lines in zip(xs,('L2 功能进程','安全拟合器','26022 Book 功能出口','消费者'),
    (('三路解析、规范化、去重','仅按L2源时间比较','保留同事件延迟与原件证据'),
     ('有效事件生成完整十档Book','缺口或切面未证实：PARTIAL','增量计算受单位／切面证明约束'),
     ('/ws/l2-book','兼容别名 /ws/l2/book','Book-only IPC / 独立最新池'),
     ('URL指定股票后自动推送','接收最新Book，无需回补历史','慢消费者合并中间最新版本'))):
    f.box((x,1275,x+350,1475),title,lines)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,1375),(b,1375)])
f.text((55,1530),'L2：先推送，异步保存最新状态；新纪录慢事件原件经有界异常线程留存。',27,color=MUTED)
f.text((55,1580),'统一日清只作用于实时池、实时表与专用 WAL；历史数据与待审核异常不在清理范围。',25,color=MUTED)
f.save('data-platform-realtime-flow.png')

f=Figure(1220,'历史数据采集与发布流转','来源、交付、正式发布和只读查询分层；任务启用状态不等于接口存在')
f.section(158,'行情、基础资料、权息与财务')
for x,title,lines in zip(xs,('历史行情来源','分域采集与交付','Linux 接收与核验','历史 ClickHouse'),
    (('TDX / 经确认的 QMT 回填','日线、分钟线与原生高周期','资料、权息与财务来源'),
     ('Windows 行情采集 / Delivery','Linux 非行情日增','行情交付可恢复，等待 ACK'),
     ('行情摘要、身份与时标核验','非行情幂等更新和审核','行情ACK、补采独立登记'),
     ('Hikyuu：hku_base / hku_data','QMT：已发布 current 表','已入库历史不作实时日清'))):
    f.box((x,218,x+350,420),title,lines)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,319),(b,319)])
f.box((930,495,1280,675),'发布回执与补采协调',('校验通过才标记正式发布','来源缺口、暂停与审核分开','补采不会由查询请求自动触发'))
f.box((1370,495,1720,675),'行情只读读取',('Hikyuu 客户端 / SQL','8087：QMT 历史K线','按实际发布范围查询'))
f.arrow([(1105,420),(1105,495)])
f.arrow([(1545,420),(1545,495)])
f.arrow([(930,575),(665,575),(665,420)],((700,590),'ACK / 补采请求'))
f.section(710,'账户历史委托与成交',GREEN)
for x,title,lines in zip(xs,('QMT 账户历史记录','独立交付与导入','PostgreSQL','8086 只读查询'),
    (('已收盘委托与成交','与实时行情回调分开'),
     ('批次、摘要与来源核对','按当前任务配置启停'),
     ('qmt_trade_records','批次状态与数据覆盖','空批次 ≠ 尚未导入'),
     ('/api/qmt-trade-records/v1','账户、委托、成交、coverage','分页快照 / 不提供交易指令'))):
    f.box((x,775,x+350,975),title,lines,GREEN)
for a,b in ((400,490),(840,930),(1280,1370)):f.arrow([(a,875),(b,875)])
f.text((55,1040),'历史导出／下载只面向已发布数据与实际启用服务；旧实时 L2 冷盘下载链路已退役。',26,color=MUTED)
f.text((55,1090),'旧 QMT DAILY 与交易记录采集调度按明确配置启停；代码合并和 Wiki 更新不会重新启用停用任务。',25,color=MUTED)
f.text((55,1140),'历史模块不启动实时 SDK，不控制实时 source、网关、订阅或队列。',26,color=MUTED)
f.save('data-platform-historical-flow.png')
print(root)
