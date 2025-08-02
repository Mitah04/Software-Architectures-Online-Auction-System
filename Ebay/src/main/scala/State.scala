import akka.actor.typed.ActorRef
import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._
import scala.util.Random

case class AuctionState(
                    auctionId: String,
                    seller: ActorRef[SellerMessage],
                    item: String,
                    currentPrice: Double,
                    bids: List[Bid] = List.empty,
                    duration: Int = 10,
                  ) {
  def findBid(bidder: ActorRef[BidderMessage]): Option[Bid] = {
    bids.find(b => b.bidder == bidder)
  }
  
  
  def removeBid(bid: Bid): AuctionState = {
    val updatedBids = bids.filterNot(b => b.bidder == bid.bidder)
    copy(bids = updatedBids)
  }

  def addBid(bid: Bid): AuctionState = {
    // add subscriber to the auction

    copy(bids = bid :: bids)
  }

  def publish(message: BidderMessage): Unit = {
    if (bids.nonEmpty)
      bids.foreach(b => b.bidder ! message)
  }
}


case class Bid(
                bidder: ActorRef[BidderMessage],
                amount: Double
              )

case class eBayState(auctions: List[AuctionState] = List.empty) {

  def getRandomAuction(): Option[AuctionState] = {
    if (auctions.nonEmpty) {
      val randomIndex = Random.nextInt(auctions.size)
      Some(auctions(randomIndex))
    } else {
      None
    }
  }

  def findAuction(auction: AuctionState): Option[AuctionState] = {
      auctions.find(a => a.auctionId == auction.auctionId)
  }


  def applyEvent(event: Event): eBayState = event match {
    case AuctionCreated(auctionId, seller, item, price) =>
      val newAuction = AuctionState(auctionId, seller, item, price)
      copy(auctions = newAuction :: auctions)
    case AuctionRetrieved(auction, replyTo) =>
      this
    case AuctionCancelled(auction, seller) =>
      copy(auctions = auctions.filterNot(a => a.auctionId == auction.auctionId))
    case AuctionListRetrieved(auctions, replyTo) =>
      this
    case BidPlaced(auction, price, bidder) =>
      val updatedAuction = auction.copy(currentPrice = price, bids = Bid(bidder, price) :: auction.bids)
      copy(auctions = updatedAuction :: auctions)
    case BidWithdrawn(auction, bid) =>
      val updatedAuction = auction.copy(bids = auction.bids.filterNot(b => b.bidder == bid.bidder))
      copy(auctions = updatedAuction :: auctions)
    case AuctionUpdated(auction) =>
      val updatedAuction = auction.copy(duration = auction.duration - 1)
      copy(auctions = updatedAuction :: auctions)
    case AuctionEnded(auction) =>
      copy(auctions = auctions.filterNot(a => a.auctionId == auction.auctionId))

  }
}
