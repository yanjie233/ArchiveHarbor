package ui
import("fmt";"strings")
const PasswordQuestion="本压缩包是否有密码？\n\n⚠️暂时跳过后如果需要密码，请在机器人提示后10分钟内输入。超时后压缩包会被销毁，流量仍会扣除。"
type Progress struct{Name string;UID int64;Phase string;Done,Total,Rate int64}
func pretty(n int64)string{if n>=1_000_000_000{return fmt.Sprintf("%.1f GB",float64(n)/1e9)};return fmt.Sprintf("%.1f MB",float64(n)/1e6)}
func rate(n int64)string{if n>=1_000_000{return fmt.Sprintf("%.1f MB/s",float64(n)/1e6)};return fmt.Sprintf("%.1f KB/s",float64(n)/1e3)}
func(p Progress)Text()string{pct:=0;if p.Total>0{pct=int(p.Done*100/p.Total);if pct>100{pct=100}};cells:=pct/10;if pct%10>=5{cells++};if cells>10{cells=10};bar:=strings.Repeat("■",cells)+strings.Repeat("□",10-cells);phase:=map[string]string{"downloading":"下载中","extracting":"解压中","uploading":"上传中","queued":"排队中","waiting_password":"等待密码","paused":"已暂停","done":"已完成","error":"失败"}[p.Phase];if phase==""{phase=p.Phase};return fmt.Sprintf("文件: %s\n\nUID: %d\n\n%s %s（%d%%）\n\n%s / %s\n速度：%s",p.Name,p.UID,bar,phase,pct,pretty(p.Done),pretty(p.Total),rate(p.Rate))}
type Account struct{UID int64;Group,Mode string;PremiumUntil string;Daily,Weekly,Checkin,Locked int64;Unlimited bool}
func(a Account)Text()string{group:=a.Group;if a.Unlimited{group="管理员"};mode:=map[string]string{"preview":"高清预览","lossless":"原文件无损"}[a.Mode];if mode==""{mode=a.Mode};remaining:=func(v int64)string{if a.Unlimited{return "无限制"};return pretty(v)};return fmt.Sprintf("用户 ID：%d\n用户组：%s\n高级版到期：%s\n每日剩余：%s\n每周剩余：%s\n签到剩余：%s\n锁定流量：%s\n发送模式：%s",a.UID,group,a.PremiumUntil,remaining(a.Daily),remaining(a.Weekly),remaining(a.Checkin),pretty(a.Locked),mode)}
func HistoryCaption(name string,uid int64,password string)string{if password==""{password="无密码"};return fmt.Sprintf("文件名：%s\n用户 UID：%d\n解压密码：%s",name,uid,password)}
