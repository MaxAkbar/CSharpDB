using CSharpDB.Client.Jobs;

namespace CSharpDB.Jobs.Tests;

public sealed class ScheduleTests
{
    private static DateTimeOffset Utc(string value) => DateTimeOffset.Parse(value);

    [Fact]
    public void Intervals_UseUtcAnchor_WithoutCronRounding()
    {
        var schedule = new JobSchedule { Kind = JobScheduleKind.Interval, IntervalMinutes = 90, AnchorUtc = Utc("2026-12-01T01:17:00Z"), TimeZoneId = "UTC" };
        Assert.Equal(Utc("2026-12-01T02:47:00Z"), JobScheduleEvaluator.Next(schedule, schedule.AnchorUtc));
        Assert.Equal(schedule.AnchorUtc, JobScheduleEvaluator.Next(schedule, schedule.AnchorUtc, true));
        Assert.Equal(Utc("2026-12-01T04:17:00Z"), JobScheduleEvaluator.LastDue(schedule, schedule.AnchorUtc, Utc("2026-12-01T05:00:00Z")));
    }

    [Theory]
    [InlineData("* * * * * *")]
    [InlineData("@daily")]
    [InlineData("H * * * *")]
    [InlineData("not cron")]
    public void UnsupportedCron_IsRejected(string cron) => Assert.ThrowsAny<Exception>(() => JobScheduleEvaluator.Validate(new() { Kind = JobScheduleKind.Cron, Cron = cron }));

    [Fact]
    public void CronWeekdayNames_AndDayMonthIntersection_AreSupported()
    {
        var schedule = new JobSchedule { Kind = JobScheduleKind.Cron, Cron = "0 2 10 * THU", TimeZoneId = "UTC" };
        Assert.Equal(Utc("2026-12-10T02:00:00Z"), JobScheduleEvaluator.Next(schedule, Utc("2026-12-01T00:00:00Z")));
    }

    [Fact]
    public void SpringGap_DailyMovesToFirstValidTime()
    {
        var schedule = new JobSchedule { Kind = JobScheduleKind.Daily, TimeZoneId = "America/Los_Angeles", Hour = 2, Minute = 30 };
        Assert.Equal(Utc("2026-03-08T10:00:00Z"), JobScheduleEvaluator.Next(schedule, Utc("2026-03-08T08:00:00Z")));
    }

    [Fact]
    public void FallRepeat_DailyRunsOnce_IntervalCronUsesBothOffsets()
    {
        var schedule = new JobSchedule { Kind = JobScheduleKind.Daily, TimeZoneId = "America/Los_Angeles", Hour = 1, Minute = 30 };
        var times = JobScheduleEvaluator.Preview(schedule, Utc("2026-11-01T07:00:00Z"), 2);
        Assert.Equal(Utc("2026-11-01T08:30:00Z"), times[0]);
        Assert.Equal(Utc("2026-11-02T09:30:00Z"), times[1]);
        var interval = schedule with { Kind = JobScheduleKind.Cron, Cron = "*/30 * * * *" };
        Assert.Equal(Utc("2026-11-01T09:00:00Z"), JobScheduleEvaluator.Next(interval, Utc("2026-11-01T08:30:00Z")));
    }

    [Fact]
    public void InvalidZoneAndZeroInterval_DoNotFallBack()
    {
        Assert.Throws<TimeZoneNotFoundException>(() => JobScheduleEvaluator.Validate(new() { TimeZoneId = "missing/zone" }));
        Assert.Throws<ArgumentException>(() => JobScheduleEvaluator.Validate(new() { Kind = JobScheduleKind.Interval, IntervalMinutes = 0 }));
    }
}
