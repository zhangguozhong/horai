using System;
using Horai;

static partial class Verify
{
    static void TestPlaybackClock()
    {
        var c = new PlaybackClock(10);
        Check(c.Advance(.035,1,1,false,out _) == 0 && c.Fraction == .5f);
        Check(c.Advance(.02,1,1,false,out int due) == 1 && due == 2 && c.Fraction == 1);
        c.Advance(.04,2,1,true,out _);
        Check(c.Reserve > 0);
        Check(c.Advance(.001,100,98,true,out _) == 32);
        c.Reset(0);
        Check(c.Reserve == 0 && c.Fraction == 0);
        var other = new PlaybackClock(20,1);
        Check(other.Advance(.01,1,1,false,out _) == 0 && other.Fraction == .5f);
        Check(other.Advance(.01,1,1,false,out _) == 1);
        Check(PlaybackClock.GapRate(1,1,.1,1,false) == .7);
    }
}
