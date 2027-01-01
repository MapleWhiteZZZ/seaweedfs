# g4.sh <set> <rounds> <variants>
case $1 in
1) export CASES="SYNCERS=8 MIX=0 SECS=3
SYNCERS=2 MIX=0 SECS=3
SYNCERS=1 MIX=0 SECS=3" ;;
2) export CASES="SYNCERS=1 MIX=1 SECS=4
SYNCERS=8 MIX=1 SECS=4
SYNCERS=8 MIX=0 SECS=3 THINKUS=3000" ;;
4) export CASES="SYNCERS=8 MIX=0 SECS=60
SYNCERS=1 MIX=1 SECS=60" ;;
esac
shift; bash swbci/gm.sh "$@"
