import akka.actor.typed.scaladsl.{ActorContext, Behaviors}
import akka.actor.typed.{ActorRef, Behavior}



class SellerState(name:String, account: Int) {
  private val sellerName = name
  private val accountNumber = account
  var auctions: List[AuctionState] = List.empty


  def getName(): String = sellerName

  def addAuction(auciton: AuctionState): Unit = auctions = auciton :: auctions

  def removeAuction(auciton: AuctionState): Unit = {
    auctions = auctions.filterNot(a => a.auctionId == auciton.auctionId)
  }

  def getAuction(index: Int): Option[AuctionState] = auctions.lift(index)

}

object Seller {
  def apply(name: String, account: Int): Behavior[SellerMessage] =
    Behaviors.setup { context =>
      val sellerState = new SellerState(name, account)
      active(sellerState)
    }

  private def active(sellerState: SellerState): Behavior[SellerMessage] =
    Behaviors.setup{ context =>
      Behaviors.receiveMessage {
        case CreateAuctionRequest(item, price, ebay) =>
          context.log.info(s"${sellerState.getName()} requesting to create auction for $item")
          ebay ! CreateAuction(context.self, item, price, ebay)
          Behaviors.same
        case AuctionCreationResponse(auction) =>
          sellerState.addAuction(auction)
          context.log.info(s"${sellerState.getName()} successfully created auction ${auction.auctionId} for ${auction.item}")
          Behaviors.same
        case CancelAucitonRequest(index, ebay) =>
          val auction = sellerState.getAuction(index).get
          sellerState.removeAuction(auction)
          context.log.info(s"${sellerState.getName()} requesting to cancel auction ${auction.auctionId} for ${auction.item}")
          ebay ! CancelAuction(context.self, auction)
          Behaviors.same
        case AuctionCancellationResponse(auction) =>
          context.log.info(s"${sellerState.getName()} successfully cancelled auction ${auction.auctionId} for ${auction.item}")
          Behaviors.same
      }
}

  def spawn(context: ActorContext[_], name: String, account: Int, bank: ActorRef[BankMessage]): ActorRef[SellerMessage] = {
    bank ! RegisterAccount(account)
    context.spawn(Seller(name, account), name)
  }
}

