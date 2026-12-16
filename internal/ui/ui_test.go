package ui
import("strings";"testing")
func TestProgressTenCellsAndMeasuredValues(t *testing.T){v:=Progress{Name:"a.zip",UID:42,Phase:"downloading",Done:9_200_000,Total:135_400_000,Rate:311_700};s:=v.Text();for _,p:=range []string{"文件: a.zip","UID: 42","■□□□□□□□□□ 下载中（6%）","9.2 MB / 135.4 MB","速度：311.7 KB/s"}{if !strings.Contains(s,p){t.Fatalf("missing %q in %q",p,s)}}}
func TestPersonalAccountAndUnlimited(t *testing.T){p:=Account{UID:42,Group:"admin",Mode:"lossless",Unlimited:true};s:=p.Text();if !strings.Contains(s,"无限制")||!strings.Contains(s,"原文件无损"){t.Fatal(s)}}
func TestPasswordWarningAndHistoryCaption(t *testing.T){if !strings.Contains(PasswordQuestion,"本压缩包是否有密码？")||!strings.Contains(PasswordQuestion,"10分钟"){t.Fatal(PasswordQuestion)};s:=HistoryCaption("test.zip",42,"secret");if !strings.Contains(s,"解压密码：secret")||!strings.Contains(s,"UID：42"){t.Fatal(s)};if !strings.Contains(HistoryCaption("x.zip",42,""),"无密码"){t.Fatal("missing no-password label")}}
