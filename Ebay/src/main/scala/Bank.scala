import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.{ActorRef, Behavior}

case class BankState(accounts: List[Int]){
  def addAccount(accountId: Int): BankState = copy(accounts = accountId :: accounts)
  
  def isRegistered(accountId: Int): Boolean = accounts.contains(accountId)
}

object Bank {
  def apply(): Behavior[BankMessage] =
    Behaviors.setup { context =>
      val initialState = BankState(accounts = List.empty)
      active(initialState)
    }

  private def active(state: BankState): Behavior[BankMessage] =
    Behaviors.receive { (context, message) =>
      message match {
        case RegisterAccount(accountId) =>
          if (! state.isRegistered(accountId)) {
            context.log.info(s"Registering account with ID: $accountId")
            val updatedState = state.addAccount(accountId)
            active(updatedState)
          } else {
            context.log.info(s"Account with ID: $accountId is already registered")
            Behaviors.same
          }
        case NotifyAuctionSuccess(bidder, seller, auction) =>
          context.log.info(s"Notifying bidder and seller about auction success for auction ID: ${auction.auctionId}")
          bidder ! AuctionSuccessNotificationBidder(auction)
          seller ! AuctionSuccessNotificationSeller(auction)
          Behaviors.same
      }
    }
}