package lab.m1;
import static lab.m1.Decision.Sample.*;
import static lab.m1.Decision.WriteRole.LOCAL_LEADER;
import static lab.m1.Decision.WriteRole.REMOTE_LEADER;
import java.util.Properties;
public final class DecisionTest {
    public static void main(String[] args) {
        Decision d=new Decision();
        d.step(OK,OK,OK); assert !d.ready && d.started;
        d.step(OK,OK,OK); assert d.ready;
        d.step(FAIL,FAIL,UNKNOWN); d.step(FAIL,FAIL,UNKNOWN);
        assert d.faults[0]==2 && d.faults[1]==0 && d.missing[2]==2 && !d.ready;
        d.step(UNKNOWN,UNKNOWN,OK); assert d.faults[0]==2;
        Properties p=new Properties(); d.save(p); d=Decision.restore(p);
        d.step(OK,OK,OK); assert !d.ready && d.faults[0]==0;
        d.step(OK,OK,OK); assert d.ready;
        d.step(OK,FAIL,OK); d.step(OK,FAIL,OK); assert !d.ready && d.faults[1]==2;
        d.step(UNKNOWN,OK,OK); assert d.faults[1]==2;
        d.step(OK,OK,FAIL); d.step(OK,OK,FAIL); assert d.faults[2]==2 && d.faults[1]==0;
        Decision remote = new Decision();
        remote.step(REMOTE_LEADER, UNKNOWN, UNKNOWN, UNKNOWN);
        assert !remote.started && !remote.ready && remote.missing[1] == 0;
        remote.step(REMOTE_LEADER, OK, UNKNOWN, UNKNOWN);
        assert remote.started && !remote.ready;
        remote.step(REMOTE_LEADER, OK, UNKNOWN, UNKNOWN);
        assert remote.ready && remote.missing[1] == 0 && remote.missing[2] == 0;
        remote = Decision.restore(snapshot(remote));
        remote.step(Decision.WriteRole.UNKNOWN, OK, OK, OK);
        remote.step(Decision.WriteRole.UNKNOWN, OK, OK, OK);
        assert !remote.ready && remote.missing[1] == 2 && remote.faults[0] == 0;
        remote.step(LOCAL_LEADER, OK, OK, OK);
        assert !remote.ready;
        remote.step(LOCAL_LEADER, OK, OK, OK);
        assert remote.ready;
        remote.step(LOCAL_LEADER, OK, FAIL, FAIL);
        remote.step(LOCAL_LEADER, OK, FAIL, FAIL);
        assert !remote.ready && remote.faults[1] == 2 && remote.faults[2] == 2;
        remote.step(REMOTE_LEADER, OK, UNKNOWN, UNKNOWN);
        assert !remote.ready && remote.faults[1] == 0 && remote.faults[2] == 0;
        remote.step(REMOTE_LEADER, OK, UNKNOWN, UNKNOWN);
        assert remote.ready;
        System.out.println("M1 decision sequence passed");
    }

    private static Properties snapshot(Decision decision) {
        Properties result = new Properties();
        decision.save(result);
        return result;
    }
}
