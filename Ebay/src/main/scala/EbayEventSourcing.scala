import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.{ActorContext, Behaviors}
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import java.util.UUID



object EBayEventSourcing {
  def apply(): Behavior[Command] = Behaviors.setup { context =>
    EventSourcedBehavior[Command, Event, eBayState](
      persistenceId = PersistenceId("eBay", "singleton"),
      emptyState = eBayState(),
      commandHandler = commandHandler(context),
      eventHandler = (state, event) => state.applyEvent(event)
    )
  }

  private def commandHandler(
                              context: ActorContext[Command], 
                            ): (eBayState, Command) => Effect[Event, eBayState] = { (state, command) =>
    command match {
      case CreateAuction(seller, item, price, ebay) =>
        context.log.info(s"Creating auction for item $item with price $price")
        val auctionId = UUID.randomUUID().toString
        val auction = AuctionState(auctionId, seller, item, price)
        val event = AuctionCreated(auctionId, seller, item, price)
        Effect
          .persist(event)
          .thenReply(seller)(_ => AuctionCreationResponse(auction))

      case GetAuctions(replyTo) =>
        context.log.info("Getting auction")
        val auction = state.getRandomAuction()
        val event = AuctionRetrieved(auction, replyTo)
        Effect.persist(event).thenReply(replyTo)(state => AuctionRetrievalResponse(auction))
      case CancelAuction(seller, auction) =>
        context.log.info(s"Cancelling auction ${auction.auctionId}")
        val event = AuctionCancelled(auction, seller)
        Effect.persist(event).thenReply(seller)(_ => AuctionCancellationResponse(auction))
      case GetAuctionsList(replyTo) =>
        context.log.info("Getting auction list")
        val event = AuctionListRetrieved(state.auctions, replyTo)
        Effect.persist(event).thenReply(replyTo)(_ => AuctionListRetrievalResponse(state.auctions))
      case PlaceBid(auction, price, bidder) =>
        val chosenAuction: Option[AuctionState] = state.findAuction(auction)
        chosenAuction match{
          case Some(auction) =>
            if (price <= auction.currentPrice) {
              context.log.info(s"Price $price is too low for auction ${auction.auctionId}, current price is ${auction.currentPrice}")
              Effect.none.thenReply(bidder.getActorRef)(_ => BidPlacedResponse(None, price))
            } else {
              context.log.info(s"Placing bid for auction ${auction.auctionId} with price $price")
              val updatedAuction = auction.addBid(Bid(bidder.getActorRef, price))
              val event = BidPlaced(auction, price, bidder.getActorRef)

              auction.publish( BidPlacedNotification(updatedAuction, bidder.getName(), price))
              Effect.persist(event).thenReply(bidder.getActorRef)(_ => BidPlacedResponse(Some(updatedAuction), price))
            }
        }
      case WithdrawBid(auction, bidder, ebay) =>
        val chosenBid: Option[Bid] = auction.findBid(bidder)
        println(chosenBid)
        chosenBid match{
          case Some(bid) =>
            context.log.info(s"Withdrawing bid for auction ${auction.auctionId} with item ${auction.item}")
            val updatedAuciton = auction.removeBid(bid)
            val event = BidWithdrawn(auction, bid)
            Effect.persist(event).thenReply(bidder)(_ => BidWithdrawnResponse())
          case None =>
            context.log.info(s"No bid to withdraw for auction ${auction.auctionId}")
            Effect.none
        }
    }
  }
}
