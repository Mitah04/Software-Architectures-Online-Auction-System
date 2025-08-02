import akka.actor.typed.scaladsl.{ActorContext, Behaviors}
import akka.actor.typed.{ ActorRef, Behavior}



// Bidder wrapper class
class BidderState(ref: ActorRef[BidderMessage],name:String, account: Int) {
  private val bidderName = name
  private val accountNumber = account
  var auctions: List[AuctionState] = List.empty
  private var chosenAuction: Option[AuctionState] = None

  def getName(): String = bidderName

  def chooseAuction(auction: Option[AuctionState]): Unit = chosenAuction = auction
  
  def getCurrentAuction(): Option[AuctionState] = chosenAuction


  def addAuction(auciton: AuctionState): Unit = auctions = auciton :: auctions

  def removeAuction(auciton: AuctionState): Unit = {
    auctions = auctions.filterNot(a => a.auctionId == auciton.auctionId)
  }

  def getAuction(index: Int): Option[AuctionState] = auctions.lift(index)

  def getActorRef: ActorRef[BidderMessage] = ref
}

object Bidder {
  def apply(name: String, account: Int): Behavior[BidderMessage] =
    Behaviors.setup { context =>
      val bidderState = new BidderState(context.self, name, account)
      active(bidderState)
    }

  private def active(bidderState: BidderState): Behavior[BidderMessage] =
    Behaviors.receive { (context, message) =>
      message match {
        case GetAuctionsRequest(bidder, ebay) =>
          context.log.info(s"${bidderState.getName()} sending request to get auctions")
          ebay ! GetAuctions(bidder)
          Behaviors.same
        case AuctionRetrievalResponse(auction) =>
          bidderState.chooseAuction(auction)
          auction match {
            case None => context.log.info(s"${bidderState.getName()} could not retrieve any auctions")
            case Some(auction) =>
              bidderState.addAuction(auction)
              context.log.info(s"${bidderState.getName()} retrieved auction ${auction.auctionId} for ${auction.item} with price ${auction.currentPrice}")
          }
          Behaviors.same
        case GetAuctionsListRequest(bidder, ebay) =>
          context.log.info(s"${bidderState.getName()} sending request to get auctions list")
          ebay ! GetAuctionsList(bidder)
          Behaviors.same
        case AuctionListRetrievalResponse(auctions) =>
          if (auctions.isEmpty) {
            context.log.info(s"${bidderState.getName()} could not retrieve any auctions")
          } else {
            var message = s"${bidderState.getName()} retrieved auction list, Auctions: "
            auctions.foreach(auction => message += s" ${auction.auctionId}, with item ${auction.item}.")
            context.log.info(message)
          }
          Behaviors.same
        case PlaceBidRequest( price, ebay) =>
          val auction = bidderState.getCurrentAuction()
          auction match {
            case Some(auction) =>
              context.log.info(s"${bidderState.getName()} sending request to place bid for auction ${auction.auctionId} with price ${auction.currentPrice}")
              ebay ! PlaceBid(auction, price, bidderState)
            case None => context.log.info(s"${bidderState.getName()} could not place bid, no auction chosen")
          }
          Behaviors.same
        case BidPlacedResponse(auction, price) =>
          auction match {
            case None => context.log.info(s"${bidderState.getName()} could not place bid, due to insufficient price")
            case Some(auction) =>
              bidderState.addAuction(auction)
              context.log.info(s"${bidderState.getName()} successfully placed bid for auction ${auction.auctionId} with price $price")
          }
          Behaviors.same
        case BidPlacedNotification(auction, bidderName, price) =>
          context.log.info(s"${bidderState.getName()} received notification that $bidderName placed bid for auction ${auction.auctionId} with price $price")
          Behaviors.same
        case WithdrawBidRequest(index, ebay) =>
          val auction = bidderState.getAuction(index)
          auction match
            case Some(auction) =>
              context.log.info(s"${bidderState.getName()} sending request to withdraw bid for auction ${auction.auctionId} with item ${auction.item}")
              ebay ! WithdrawBid(auction, context.self, ebay)
            case None => context.log.info(s"${bidderState.getName()} could not withdraw bid, no auction chosen")
          Behaviors.same
        case BidWithdrawnResponse() =>
          context.log.info(s"${bidderState.getName()} successfully withdrawn bid")
          Behaviors.same
      }
    }

  def spawn(context: ActorContext[_], name: String, account: Int, bank: ActorRef[BankMessage]): ActorRef[BidderMessage] = {
    bank ! RegisterAccount(account)
    context.spawn(Bidder(name, account), name)

  }
}
