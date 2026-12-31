"""두 설비에서 생산되는 수치 표본과 순번 기반 복구를 모의한다."""


def sample(line,n,fault=False):
    """온도는 °C, 진동은 mm/s, 습도는 %, 압력은 kPa다."""
    if line not in (0,1) or n<1:
        raise ValueError("센서 식별")
    spike=max(0,n-6) if fault else 0
    return [n,61+line*2+n%4+spike*9,round(1.9+(n%3)*.1+spike*2,2),
            41+(n+line)%5,102+n%4+spike*3]


def reconcile(rows,end):
    """동일 순번의 상충 값은 덮어쓰지 않고 누락과 역순을 구분한다."""
    seen={}
    duplicate=late=high=0
    for row in rows:
        n=row[0]
        if len(row)!=5 or not 1<=n<=end:
            raise ValueError("표본 범위")
        if n in seen:
            if seen[n]!=row:
                raise ValueError("순번 충돌")
            duplicate+=1
            continue
        late+=n<high
        high=max(n,high)
        seen[n]=row
    return dict(points=[seen[n] for n in sorted(seen)],late=late,duplicates=duplicate,
                missing=[n for n in range(1,end+1) if n not in seen])


def stream(line,mode):
    """끊긴 8번이 뒤늦게 재전송되는 장면을 재현한다."""
    if mode not in ("normal","fault","gap","recover"):
        raise ValueError("표본 시나리오")
    rows=[sample(line,i,mode=="fault") for i in range(1,11)]
    if mode in ("gap","recover"):
        missing=rows.pop(7)
        if mode=="recover":
            rows.extend([missing,missing])
    return reconcile(rows,10)
