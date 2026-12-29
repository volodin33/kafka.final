using System.Text;
using Marketplace.Cli;
using Marketplace.Contracts;
using Xunit;

namespace Marketplace.Tests;

public sealed class BanTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("{")]
    [InlineData("null")]
    [InlineData("""{"revision":0,"product_ids":[],"updated_at":"2026-12-28T00:00:00Z"}""")]
    [InlineData("""{"revision":1,"product_ids":null,"updated_at":"2026-12-28T00:00:00Z"}""")]
    [InlineData("""{"revision":1,"product_ids":[" "],"updated_at":"2026-12-28T00:00:00Z"}""")]
    [InlineData("""{"revision":1,"product_ids":["a","a"],"updated_at":"2026-12-28T00:00:00Z"}""")]
    [InlineData("""{"revision":1,"product_ids":["a"],"product_ids":[],"updated_at":"2026-12-28T00:00:00Z"}""")]
    [InlineData("""{"revision":1,"product_ids":[]}""")]
    public void InvalidSnapshotCannotClearBans(string? input)
    {
        Assert.Null(BanSnapshot.Read(input is null ? null : Encoding.UTF8.GetBytes(input)));
    }

    [Fact]
    public void SnapshotChangesPreserveExactIdsAndReplaceTheWholeList()
    {
        var initial = BanSnapshot.Read("""{"revision":1,"product_ids":[],"updated_at":"2026-12-28T00:00:00Z"}"""u8.ToArray());
        Assert.NotNull(initial);
        var first = BanList.Change(initial, "product-007", true);
        var second = BanList.Change(first, "PRODUCT-007", true);
        var third = BanList.Change(second, "PRODUCT-007", true);
        var last = BanList.Change(third, "product-007", false);
        Assert.Empty(initial.ProductIds);
        Assert.Equal(["product-007", "PRODUCT-007"], third.ProductIds);
        Assert.Equal("PRODUCT-007", Assert.Single(last.ProductIds));
        Assert.Equal(5, last.Revision);
        Assert.Equal(DateTimeKind.Utc, last.UpdatedAt.Kind);
    }
}
