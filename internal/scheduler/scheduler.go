package scheduler

import("context";"errors";"sync";"time")

// Gate makes an explicit cancel-confirmation pause expire without another callback.
type Gate struct{mu sync.Mutex;until time.Time;changed chan struct{}}
func NewGate()*Gate{return &Gate{changed:make(chan struct{})}}
func(g *Gate)signal(){close(g.changed);g.changed=make(chan struct{})}
func(g *Gate)Pause(d time.Duration){g.mu.Lock();defer g.mu.Unlock();g.until=time.Now().Add(d);g.signal()}
func(g *Gate)Resume(){g.mu.Lock();defer g.mu.Unlock();g.until=time.Time{};g.signal()}
func(g *Gate)Paused()bool{g.mu.Lock();defer g.mu.Unlock();return time.Now().Before(g.until)}
func(g *Gate)Wait(ctx context.Context)error{for{if e:=ctx.Err();e!=nil{return e};g.mu.Lock();wait:=time.Until(g.until);ch:=g.changed;g.mu.Unlock();if wait<=0{return nil};t:=time.NewTimer(wait);select{case<-ctx.Done():t.Stop();return ctx.Err();case<-ch:t.Stop();case<-t.C:}}}

type Pool struct{mu sync.Mutex;limit,running int;closed bool;changed chan struct{};wg sync.WaitGroup}
func NewPool(limit int)*Pool{if limit<1{limit=1};return &Pool{limit:limit,changed:make(chan struct{})}}
func(p *Pool)signal(){close(p.changed);p.changed=make(chan struct{})}
func(p *Pool)SetLimit(n int){if n<1{return};p.mu.Lock();defer p.mu.Unlock();p.limit=n;p.signal()}
func(p *Pool)Submit(ctx context.Context,fn func(context.Context)){p.mu.Lock();if p.closed{p.mu.Unlock();return};p.wg.Add(1);p.mu.Unlock();go func(){defer p.wg.Done();for{p.mu.Lock();if p.closed||ctx.Err()!=nil{p.mu.Unlock();return};if p.running<p.limit{p.running++;p.mu.Unlock();break};ch:=p.changed;p.mu.Unlock();select{case<-ctx.Done():return;case<-ch:}};defer func(){p.mu.Lock();p.running--;p.signal();p.mu.Unlock()}();fn(ctx)}()}
func(p *Pool)Close(){p.mu.Lock();p.closed=true;p.signal();p.mu.Unlock();p.wg.Wait()}

type DiskBudget struct{mu sync.Mutex;free func()(int64,error);reserve int64;claims map[string]int64}
func NewDiskBudget(free func()(int64,error),reserve int64)*DiskBudget{return &DiskBudget{free:free,reserve:reserve,claims:map[string]int64{}}}
var ErrDiskSpace=errors.New("insufficient disk space")
// Claim represents future bytes not already reflected in filesystem free space.
func(d *DiskBudget)Reserve(id string,bytes int64)error{d.mu.Lock();defer d.mu.Unlock();free,e:=d.free();if e!=nil{return e};needed:=d.reserve;for k,v:=range d.claims{if k!=id{needed+=v}};if bytes<0||bytes>free||needed>free-bytes{return ErrDiskSpace};d.claims[id]=bytes;return nil}
func(d *DiskBudget)Release(id string){d.mu.Lock();defer d.mu.Unlock();delete(d.claims,id)}
