using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gregor.Core.Kafka;
using NSubstitute;

namespace Gregor.Core.Tests;

/// <summary>
/// Before a reset, Gregor checks the group has no active members. When that check itself fails, it must not report
/// "0 active members": the preview fails and nothing is written. A group that doesn't exist yet is fine.
/// </summary>
public class ResetGroupCheckTests
{
    private static readonly ClusterConnection Conn = new() { Name = "local", BootstrapServers = "localhost:9092" };
    private static readonly ResetOffsetsRequest Request = new()
    {
        ClusterId = Conn.Id, GroupId = "billing-service", Topic = "orders", Strategy = ResetStrategy.Earliest,
    };

    /// <summary>Thrown by GetMetadata, the step after the group check: seeing it means the check let the reset through.</summary>
    private sealed class PastTheGroupCheck : Exception;

    private static (ClusterService Service, IAdminClient Admin) Cluster(ErrorCode describeError)
    {
        var admin = Substitute.For<IAdminClient>();
        var report = new DescribeConsumerGroupsReport
        {
            ConsumerGroupDescriptions =
            [
                new ConsumerGroupDescription
                {
                    GroupId = Request.GroupId, State = ConsumerGroupState.Unknown, Members = [], Error = new Error(describeError),
                },
            ],
        };
        admin.DescribeConsumerGroupsAsync(Arg.Any<IEnumerable<string>>(), Arg.Any<DescribeConsumerGroupsOptions>())
            .Returns<Task<DescribeConsumerGroupsResult>>(_ => throw new DescribeConsumerGroupsException(report));
        admin.GetMetadata(Arg.Any<string>(), Arg.Any<TimeSpan>()).Returns(_ => throw new PastTheGroupCheck());

        var factory = Substitute.For<IKafkaClientFactory>();
        factory.GetConnectionAsync(Conn.Id, Arg.Any<CancellationToken>()).Returns(Conn);
        factory.CreateAdmin(Conn).Returns(admin);
        return (new ClusterService(factory, TimeProvider.System), admin);
    }

    [Theory]
    [InlineData(ErrorCode.Local_TimedOut)]
    [InlineData(ErrorCode.GroupAuthorizationFailed)]
    [InlineData(ErrorCode.GroupCoordinatorNotAvailable)]
    public async Task A_failed_group_check_stops_the_preview(ErrorCode error)
    {
        var (service, _) = Cluster(error);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => service.PreviewResetAsync(Request, TestContext.Current.CancellationToken));
        Assert.Contains("Couldn't check whether billing-service has active members", ex.Message);
    }

    [Fact]
    public async Task A_failed_group_check_stops_apply_before_anything_is_written()
    {
        var (service, admin) = Cluster(ErrorCode.Local_TimedOut);
        var confirmed = new ResetPreview(Request.GroupId, Request.Topic, "Empty", 0, [new ResetPreviewRow(0, 40, 0, 0, 100)], null);
        await Assert.ThrowsAsync<InvalidOperationException>(() => service.ApplyResetAsync(Request, confirmed, TestContext.Current.CancellationToken));
        await admin.DidNotReceiveWithAnyArgs().AlterConsumerGroupOffsetsAsync(default!, default);
        await admin.DidNotReceiveWithAnyArgs().DeleteConsumerGroupOffsetsAsync(default!, default!, default);
    }

    [Fact]
    public async Task A_group_that_does_not_exist_yet_can_be_reset()
    {
        // Newer brokers answer GroupIdNotFound (older ones succeed with state Dead): the reset creates the group's commits.
        var (service, _) = Cluster(ErrorCode.GroupIdNotFound);
        await Assert.ThrowsAsync<PastTheGroupCheck>(() => service.PreviewResetAsync(Request, TestContext.Current.CancellationToken));
    }
}
