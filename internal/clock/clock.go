// Package clock defines billing boundaries, independent of host timezone.
package clock
import("fmt";"time";_ "time/tzdata")
var Shanghai=func()*time.Location{l,e:=time.LoadLocation("Asia/Shanghai");if e!=nil{panic(e)};return l}()
func DayKey(t time.Time)string{return t.In(Shanghai).Format("2006-01-02")}
// Sunday 23:59 belongs to the new billing week. Shift a minute so ISO weeks agree.
func WeekKey(t time.Time)string{y,w:=t.In(Shanghai).Add(time.Minute).ISOWeek();return fmt.Sprintf("%04d-W%02d",y,w)}
func NextDay(t time.Time)time.Time{v:=t.In(Shanghai);return time.Date(v.Year(),v.Month(),v.Day()+1,0,0,0,0,Shanghai)}
func NextWeek(t time.Time)time.Time{v:=t.In(Shanghai);days:=(7-int(v.Weekday()))%7;at:=time.Date(v.Year(),v.Month(),v.Day()+days,23,59,0,0,Shanghai);if !at.After(v){at=at.AddDate(0,0,7)};return at}
